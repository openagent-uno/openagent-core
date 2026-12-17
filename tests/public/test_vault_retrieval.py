"""Exercise shared, revision-bound retrieval through public host contracts."""
import asyncio
import json
from dataclasses import replace
import os
import unittest
from unittest import mock
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import create_async_engine

from openagent_core import ExecutionContext, PrincipalRef
from openagent_core.memory import document_exposure
from openagent_core.memory.vault.document_store import lexical_form, recall_terms
from openagent_core.memory.vault.documents import RevisionConflict, SqlDocumentVault
from openagent_core.memory.vault.retrieval import RecallDiagnostics, VaultRetrieval, VaultSource


def words(prefix, count):
    """Distinct alphabetic words that no tokenizer splits or changes."""
    return [prefix + chr(97 + i // 26) + chr(97 + i % 26) for i in range(count)]


class Policy:
    def __init__(self):
        self.observed = []
        self.revoked = set()

    async def authorize(self, context, action, resource, *, audience=()):
        self.observed.append((context.agent_id, resource.resource_id, action, audience))
        return resource.resource_id not in self.revoked


class PassageRetrieval(unittest.IsolatedAsyncioTestCase):
    url = "sqlite+aiosqlite://"

    async def asyncSetUp(self):
        self.engine = create_async_engine(self.url)
        self.addAsyncCleanup(self.engine.dispose)
        self.policy = Policy()

        async def space(ctx):
            return ctx.scopes[0]

        self.vault = SqlDocumentVault(self.engine, self.policy, space)
        await self.vault.initialize()
        principal = PrincipalRef("test", uuid4().hex, "viewer")
        self.actor = ExecutionContext(principal, principal, principal, "request", "reader",
                                      (principal,), ("private",))
        self.shared = replace(self.actor, agent_id="library", scopes=("general",))
        self.refs = []
        self.calls = []

    async def sources(self, ctx):
        self.assertEqual(self.actor, ctx)
        return list(self.refs)

    async def embed(self, texts):
        self.calls.append(texts)
        return [[1., 0.] if "astronom" in text.lower() or "orbit" in text.lower()
                else [0., 1.] for text in texts]

    def retrieval(self, **options):
        options.setdefault("embed", self.embed)
        options.setdefault("embedding_key", "model:1:2")
        return VaultRetrieval(self.vault, resolve_sources=self.sources, **options)

    async def add(self, actor, path, content, blocks=None):
        await self.vault.write(actor, path, content, expected_revision=0)
        self.refs.append(VaultSource(actor.agent_id, actor.scopes[0], path, 1, blocks))

    async def test_shared_lexical_and_semantic_candidates_retain_effective_actor(self):
        await self.add(self.shared, "a.md", "# Science\n<!-- block:intro -->\nAstronomy")
        await self.add(self.actor, "a.md", "Rivers and lakes.")
        await self.add(self.shared, "other.md", "No match")
        retrieval = self.retrieval()
        self.assertEqual(await retrieval.index(self.actor), 3)
        self.assertEqual(await retrieval.index(self.actor), 0)
        self.policy.observed.clear()
        hits = await retrieval.recall(self.actor, "orbit rivers")
        self.assertEqual({hit["owner_agent"] for hit in hits}, {"reader", "library"})
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.calls[-1], ["orbit rivers"])
        self.assertEqual({item[0] for item in self.policy.observed}, {"reader"})
        for space in ("private", "general"):
            for action in ("memory.read", "memory.publish"):
                self.assertGreaterEqual(self.policy.observed.count(
                    ("reader", space, action, self.actor.audience)), 2)
        self.assertEqual((await retrieval.recall(self.actor, "orbit"))[0]["excerpt"], "Astronomy")

    async def test_selective_blocks_are_filtered_before_ranking_and_embedding(self):
        await self.add(self.shared, "guide.md",
                       "# Public title\n<!-- block:hidden -->\n# Secret\nAstronomy orange\n"
                       "<!-- block:visible -->\nOrange\n\nSecond line", frozenset({"visible"}))
        await self.add(self.actor, "other.md", "Atmosphere", frozenset())
        retrieval = self.retrieval()
        self.assertEqual(await retrieval.index(self.actor), 1)
        self.assertNotIn("Secret", str(self.calls))
        blocks = await retrieval.read_blocks(self.actor)
        self.assertEqual([b["text"] for b in blocks], ["Orange\n\nSecond line"])
        self.assertEqual(blocks[0]["title"], "Public title")
        self.assertEqual(await retrieval.recall(self.actor, "astronomy"), [])
        hits = await retrieval.recall(self.actor, "orange", limit=1)
        self.assertEqual(hits[0]["block_id"], "visible")
        self.assertNotIn("Secret", str(hits))

    async def test_recheck_after_provider_and_identity_change(self):
        await self.add(self.shared, "a.md", "Astronomy")
        await self.retrieval().index(self.actor)

        async def revoke(texts):
            self.policy.revoked.add("general")
            return await self.embed(texts)

        with self.assertRaises(PermissionError):
            await self.retrieval(embed=revoke).recall(self.actor, "orbit")
        self.policy.revoked.clear()

        async def restrict(texts):
            self.refs.clear()
            return await self.embed(texts)

        with self.assertRaises(PermissionError):
            await self.retrieval(embed=restrict).recall(self.actor, "orbit")

    async def test_writer_invalidates_only_changed_passages_and_forget_removes_derivations(self):
        await self.add(self.shared, "one.md", "Astronomy")
        await self.add(self.shared, "two.md", "Astronomy again")
        retrieval = self.retrieval()
        self.assertEqual(await retrieval.index(self.actor), 2)
        await self.vault.write(self.shared, "one.md", "Water", expected_revision=1)
        with self.assertRaises(RevisionConflict):
            await retrieval.read_blocks(self.actor)
        self.refs[0] = replace(self.refs[0], revision=2)
        self.assertEqual(await retrieval.index(self.actor), 1)
        self.assertEqual([r["path"] for r in await retrieval.recall(self.actor, "orbit")], ["two.md"])
        await self.vault.forget(self.shared, "two.md", expected_revision=1)
        self.refs.pop()
        self.assertEqual(await retrieval.recall(self.actor, "astronomy"), [])
        async with self.engine.connect() as con:
            remaining = await con.scalar(sa.text(
                "SELECT count(*) FROM oa_vault_passages p JOIN oa_vault_notes n ON n.id=p.note_id "
                "WHERE n.tenant=:tenant AND n.path='two.md'"), {"tenant": self.actor.tenant_id})
            self.assertEqual(remaining, 0)

    async def test_timeout_invalid_vectors_and_cross_model_isolation(self):
        await self.add(self.actor, "a.md", "Astronomy")
        retrieval = self.retrieval()
        await retrieval.index(self.actor)

        async def hangs(texts):
            await asyncio.sleep(10)

        async def invalid(texts):
            return [[float("nan")] for _ in texts]

        for embed in (hangs, invalid):
            hits = await self.retrieval(embed=embed, timeout=.01).recall(self.actor, "astronomy")
            self.assertEqual(hits[0]["path"], "a.md")
        other = self.retrieval(embedding_key="another:2")
        self.assertEqual(await other.recall(self.actor, "orbit"), [])
        self.assertEqual(await other.index(self.actor), 1)
        self.assertEqual(await retrieval.index(self.actor), 0)

    async def test_stale_index_job_cannot_overwrite_replacement(self):
        await self.add(self.shared, "one.md", "Astronomy")

        async def replace_document(texts):
            await self.vault.write(self.shared, "one.md", "Rivers", expected_revision=1)
            return await self.embed(texts)

        with self.assertRaises(RevisionConflict):
            await self.retrieval(embed=replace_document).index(self.actor)
        self.refs[0] = replace(self.refs[0], revision=2)
        self.assertEqual(await self.retrieval().index(self.actor), 1)
        self.assertEqual(await self.retrieval().recall(self.actor, "orbit"), [])

    async def test_scope_and_tenant_filter_precede_limits(self):
        await self.add(self.actor, "named.md", "Orange fruit")
        outsider = PrincipalRef("test", uuid4().hex, "viewer")
        external = replace(self.actor, initiator=outsider, author=outsider,
                           authority=outsider, audience=(outsider,))
        await self.vault.write(external, "named.md", "Orange forbidden", expected_revision=0)
        await self.vault.write(self.shared, "named.md", "Orange forbidden", expected_revision=0)
        hits = await self.retrieval(embed=None).recall(self.actor, "Orange", limit=1)
        self.assertEqual(hits[0]["excerpt"], "Orange fruit")

    async def test_repeat_passages_make_room_for_another_authorized_block(self):
        await self.add(self.actor, "guide.md", (
            "<!-- block:intro -->\n## North\nOrbit orbit orbit\n## South\nOrbit orbit orbit\n"
            "<!-- block:other -->\nOrbit with a detailed schedule for the observatory."
        ))
        for reader in (self.retrieval(embed=None), self.single_space_retrieval()):
            full = await reader.recall(self.actor, "orbit", limit=3)
            self.assertEqual([h["block_id"] for h in full], ["intro", "intro", "other"])
            short = await reader.recall(self.actor, "orbit", limit=2)
            self.assertEqual(short, [full[0], full[2]])
            budget = len(full[0]["excerpt"]) + 9
            clipped = await reader.recall(self.actor, "orbit", limit=3, max_chars=budget)
            self.assertEqual([h["block_id"] for h in clipped], ["intro", "other"])
            self.assertEqual(clipped[1]["excerpt"], full[2]["excerpt"][:9])

    async def test_repeated_local_id_does_not_hide_vector_only_source(self):
        await self.add(self.actor, "guide.md", (
            "<!-- block:intro -->\n## First\nOrbit orbit\n## Second\nOrbit orbit"
        ))
        await self.add(self.shared, "guide.md", "<!-- block:intro -->\nAstronomy")
        reader = self.retrieval()
        self.assertEqual(await reader.index(self.actor), 3)
        self.calls.clear()
        hits = await reader.recall(self.actor, "orbit", limit=2)
        self.assertEqual([h["owner_agent"] for h in hits], ["reader", "library"])
        self.assertEqual(hits[1]["excerpt"], "Astronomy")
        self.assertEqual(self.calls, [["orbit"]])
        self.assertEqual(hits.diagnostics.lexical, 2)
        self.assertEqual(hits.diagnostics.semantic, 3)

    async def test_repeats_fill_open_positions_when_sources_are_scarce(self):
        await self.add(self.actor, "guide.md", (
            "<!-- block:scales -->\n## Alpha\nOrbit\n## Beta\nOrbit\n## Gamma\nOrbit"
        ))
        reader = self.retrieval(embed=None)
        complete = await reader.recall(self.actor, "orbit")
        short = await reader.recall(self.actor, "orbit", limit=2)
        self.assertEqual(len(complete), 3)
        self.assertEqual(short, complete[:2])

    async def test_diversity_does_not_promote_a_distant_match(self):
        await self.add(self.actor, "guide.md", (
            "<!-- block:near -->\n## A\nOrbit\n## B\nOrbit\n## C\nOrbit\n## D\nOrbit\n"
            "<!-- block:distant -->\nA brief mention of an orbit among many other concepts."
        ))
        reader = self.retrieval(embed=None)
        full = await reader.recall(self.actor, "orbit", limit=5)
        self.assertEqual([hit["block_id"] for hit in full], ["near"] * 4 + ["distant"])
        self.assertEqual(await reader.recall(self.actor, "orbit", limit=2), full[:2])

    async def test_duplicate_results_and_context_budget(self):
        await self.add(self.shared, "a.md", "Trains " * 200)
        await self.add(self.actor, "b.md", "Trains " * 200)
        hits = await self.retrieval(embed=None).recall(self.actor, "trains", max_chars=120)
        self.assertEqual(len(hits), 1)
        self.assertLessEqual(len(hits[0]["excerpt"]), 120)

    async def test_rebuild_old_markdown_without_touching_other_live_vectors(self):
        await self.add(self.actor, "a.md", "Astronomy")
        retrieval = self.retrieval()
        self.assertEqual(await retrieval.index(self.actor), 1)
        await self.add(self.actor, "b.md", "Weather")
        async with self.engine.begin() as con:
            await con.execute(sa.text("""
                DELETE FROM oa_vault_passages WHERE note_id IN (
                    SELECT id FROM oa_vault_notes WHERE tenant=:tenant AND path='b.md')
            """), {"tenant": self.actor.tenant_id})
        await self.vault.initialize()
        self.assertEqual(await retrieval.index(self.actor), 1)
        self.assertEqual((await retrieval.recall(self.actor, "weather"))[0]["path"], "b.md")
        self.assertEqual((await retrieval.recall(self.actor, "orbit"))[0]["path"], "a.md")

    async def test_revision_replaced_during_semantic_search_suppresses_stale_lexical_result(self):
        await self.add(self.actor, "a.md", "Astronomy")
        await self.retrieval().index(self.actor)
        async def replace_during_query(texts):
            await self.vault.write(self.actor, "a.md", "Rivers", expected_revision=1)
            return await self.embed(texts)
        retrieval = self.retrieval(embed=replace_during_query)
        try:
            results = await retrieval.recall(self.actor, "Astronomy")
        except RevisionConflict:
            return
        self.assertEqual(results, [])

    async def test_passage_boundaries_and_ambiguous_block_grants(self):
        content = "# Intro\n<!-- block:a -->\n## Chart\n" + ("ab " * 501) + "\n## Winter\nSnow"
        await self.add(self.actor, "a.md", content, {"a"})
        retrieval = self.retrieval(embed=None)
        hits = await retrieval.recall(self.actor, "winter")
        self.assertEqual([item["excerpt"] for item in hits], ["## Winter\nSnow"])
        self.assertEqual((await retrieval.read_blocks(self.actor))[0]["text"], content.split("-->\n")[1])
        await self.add(self.actor, "b.md", "<!-- block:b -->\nVisible\n<!-- block:b -->\nHidden", {"b"})
        with self.assertRaises(RevisionConflict):
            await retrieval.read_blocks(self.actor)
        self.assertEqual(await retrieval.recall(self.actor, "hidden"), [])

    async def test_models_never_receive_an_unauthorized_block_during_indexing(self):
        await self.add(self.shared, "a.md", "Never index", frozenset())
        self.policy.revoked.add("general")
        with self.assertRaises(PermissionError):
            await self.retrieval().index(self.actor)
        self.assertEqual(self.calls, [])

    async def test_cancellation_and_corrupt_input_cannot_become_lexical_success(self):
        await self.add(self.actor, "a.md", "Astronomy")
        await self.retrieval().index(self.actor)
        async def cancelled(_texts):
            raise asyncio.CancelledError
        with self.assertRaises(asyncio.CancelledError):
            await self.retrieval(embed=cancelled).recall(self.actor, "astronomy")
        with self.assertRaises(ValueError):
            VaultSource("arbitrary", "space", "../untrusted.md", 1)
        with self.assertRaises(ValueError):
            VaultSource("arbitrary", "space", "a.md", 1, ["<escape>"])

    async def test_single_space_document_adapter_can_serve_a_lexical_query(self):
        await self.add(self.actor, "guide.md", "<!-- block:yes -->\nRivers\n<!-- block:no -->\nLakes", {"yes"})
        class LocalReader:
            authorizer = self.policy
            read = self.vault.read
            recall = self.vault.recall
            resolve_space = staticmethod(self.vault.resolve_space)
            is_current_revision = self.vault.is_current_revision

        retrieval = VaultRetrieval(LocalReader(), resolve_sources=self.sources)
        self.assertEqual((await retrieval.recall(self.actor, "rivers"))[0]["excerpt"], "Rivers")
        self.assertEqual(await retrieval.recall(self.actor, "lakes"), [])
        self.assertEqual((await retrieval.read_blocks(self.actor))[0]["block_id"], "yes")

    async def assert_ranked_by_rarity_and_length(self, retrieval):
        # "plan" occurs everywhere and "refund" rarely. The catalog repeats
        # "plan" and mentions "refund" once, a heading-only passage holds just
        # "plan", and the answer is one short sentence.
        await self.add(self.actor, "a-catalog.md", "Each plan lists the plan name, the plan "
                       "price and the plan renewal date. " * 12 + "Refund rules live elsewhere.")
        await self.add(self.actor, "b-plans.md", "Compare the plan tiers.")
        await self.add(self.actor, "c-tiers.md", "Upgrade a plan anytime.")
        await self.add(self.actor, "d-policy.md", "Refund requests need the original receipt and order number.")
        await self.add(self.actor, "e-pricing.md", "## Plan\n### Monthly\nBilled every month.")
        await self.add(self.actor, "z-refunds.md", "Refund a cancelled plan within 14 days.")
        hits = await retrieval.recall(self.actor, "Is there a refund for my plan?")
        self.assertEqual(hits[0]["excerpt"], "Refund a cancelled plan within 14 days.")
        paths = [hit["path"] for hit in hits]
        for common in ("b-plans.md", "c-tiers.md", "e-pricing.md"):
            self.assertLess(paths.index("d-policy.md"), paths.index(common))

    def single_space_retrieval(self):
        class LocalReader:
            authorizer = self.policy
            read = self.vault.read
            recall = self.vault.recall
            resolve_space = staticmethod(self.vault.resolve_space)
            is_current_revision = self.vault.is_current_revision

        return VaultRetrieval(LocalReader(), resolve_sources=self.sources)

    async def test_short_exact_passage_outranks_long_repetitive_passage(self):
        await self.assert_ranked_by_rarity_and_length(self.retrieval(embed=None))

    async def test_single_space_adapter_ranks_passages_by_rarity_and_length(self):
        await self.assert_ranked_by_rarity_and_length(self.single_space_retrieval())

    async def assert_cooccurring_terms_rank_first(self, retrieval):
        # Two query terms occur together in many passages and the third alone
        # in a few others. Most of the corpus matches neither.
        rules = "".join(f"\n## Rule {i}\nKubernetes ingress rule {i} sends host {i} to service {i}.\n"
                        for i in range(8))
        limits = "".join(f"\n## Limit {i}\nThe web console session timeout is {i} minutes.\n"
                         for i in range(3))
        beds = "".join(f"\n## Bed {i}\nThe garden hose number {i} waters bed {i}.\n" for i in range(60))
        await self.add(self.actor, "console.md", "# Console\n" + limits)
        await self.add(self.actor, "garden.md", "# Garden\n" + beds)
        await self.add(self.actor, "ingress.md", "# Routing\n" + rules)
        hits = await retrieval.recall(self.actor, "kubernetes ingress timeout", limit=20)
        self.assertEqual([hit["path"] for hit in hits], ["ingress.md"] * 8 + ["console.md"] * 3)

    async def test_passages_matching_more_query_terms_rank_first(self):
        await self.assert_cooccurring_terms_rank_first(self.retrieval(embed=None))

    async def test_single_space_adapter_ranks_passages_matching_more_query_terms_first(self):
        await self.assert_cooccurring_terms_rank_first(self.single_space_retrieval())

    async def assert_words_without_authorized_matches_leave_the_term_budget(self, retrieval):
        # Thirty words at both ends of the question occur in no authorized
        # passage. Six occur nowhere. Twenty-four, enough to fill the budget,
        # occur in another tenant, in a note outside the grants and in an
        # ungranted block of a granted note. The one word that matches an
        # authorized passage sits in the middle.
        absent, hidden = words("absent", 6), words("hidden", 24)
        outsider = PrincipalRef("test", uuid4().hex, "viewer")
        external = replace(self.actor, initiator=outsider, author=outsider,
                           authority=outsider, audience=(outsider,))
        await self.vault.write(external, "hidden.md", " ".join(hidden), expected_revision=0)
        await self.vault.write(self.actor, "ungranted.md", " ".join(hidden), expected_revision=0)
        await self.add(self.actor, "mixed.md", "<!-- block:open -->\nOpen text\n<!-- block:closed -->\n"
                       + " ".join(hidden), frozenset({"open"}))
        await self.add(self.actor, "target.md", "The heliograph signals at dawn.")
        question = " ".join(absent[:3] + hidden[:12] + ["heliograph"] + hidden[12:] + absent[3:])
        hits = await retrieval.recall(self.actor, question, limit=20)
        self.assertEqual([hit["path"] for hit in hits], ["target.md"])
        self.assertEqual(hits.diagnostics.lexical, 1)

    async def test_words_without_authorized_matches_leave_the_term_budget(self):
        await self.assert_words_without_authorized_matches_leave_the_term_budget(
            self.retrieval(embed=None))

    async def test_single_space_adapter_skips_words_without_authorized_matches(self):
        await self.assert_words_without_authorized_matches_leave_the_term_budget(
            self.single_space_retrieval())

    async def assert_first_twenty_four_found_words_are_the_query(self, retrieval):
        # Every glossary word occurs in an authorized passage. "heliograph"
        # is the last word in both-ends order, so it is a query term only
        # while at most twenty-three glossary words precede it.
        glossary = words("gloss", 24)
        await self.add(self.actor, "glossary.md", " ".join(glossary))
        await self.add(self.actor, "target.md", "The heliograph signals at dawn.")
        within = " ".join(glossary[:11] + ["heliograph"] + glossary[11:23])
        beyond = " ".join(glossary[:12] + ["heliograph"] + glossary[12:])
        paths = [hit["path"] for hit in await retrieval.recall(self.actor, within, limit=20)]
        self.assertEqual(sorted(paths), ["glossary.md", "target.md"])
        paths = [hit["path"] for hit in await retrieval.recall(self.actor, beyond, limit=20)]
        self.assertEqual(paths, ["glossary.md"])

    async def test_first_twenty_four_found_words_are_the_query(self):
        await self.assert_first_twenty_four_found_words_are_the_query(self.retrieval(embed=None))

    async def test_single_space_adapter_uses_the_first_twenty_four_found_words(self):
        await self.assert_first_twenty_four_found_words_are_the_query(self.single_space_retrieval())

    async def assert_later_candidates_found_early_do_not_end_the_search(self, retrieval):
        # The note matching the first word of an 80-word question also holds
        # the twenty-four candidates at priorities 40 to 63. Only another note
        # holds the candidate at priority 13, so the first twenty-four
        # candidates found in authorized passages include it.
        question = words("probe", 80)
        priority = recall_terms(" ".join(question), 64)
        await self.add(self.actor, "big.md", " ".join([priority[0], *priority[40:]]))
        await self.add(self.actor, "key.md", priority[13])
        hits = await retrieval.recall(self.actor, " ".join(question), limit=20)
        self.assertEqual([hit["path"] for hit in hits], ["big.md", "key.md"])

    async def test_later_candidates_found_early_do_not_end_the_search(self):
        await self.assert_later_candidates_found_early_do_not_end_the_search(
            self.retrieval(embed=None))

    async def test_single_space_adapter_searches_candidates_before_later_ones_it_found(self):
        await self.assert_later_candidates_found_early_do_not_end_the_search(
            self.single_space_retrieval())

    async def test_single_space_adapter_bounds_native_recalls_and_exposes_only_results(self):
        # Six granted notes each hold one candidate from a different dozen,
        # so the authorized passages never contain twenty-four candidates.
        # The native recall also returns a note outside the grants and a
        # granted note whose matching words are in an ungranted block.
        question = words("topic", 80)
        priority = recall_terms(" ".join(question), 64)
        for index in range(6):
            await self.add(self.actor, f"n{index}.md", priority[index * 12])
        await self.vault.write(self.actor, "ungranted.md", " ".join(priority), expected_revision=0)
        await self.add(self.actor, "closed.md", "<!-- block:open -->\nOpen\n<!-- block:closed -->\n"
                       + " ".join(priority), frozenset({"open"}))
        recalls, reads, exposed = [], [], []

        async def receipts(scope, keys):
            exposed.extend(path for path, _ in keys)
            return tuple(f"token-{path}-{revision}" for path, revision in keys)

        async def admitted(*_args):
            return None

        vault = self.vault

        class CountingReader:
            authorizer = self.policy
            resolve_space = staticmethod(vault.resolve_space)
            is_current_revision = vault.is_current_revision
            note_receipts = staticmethod(receipts)

            async def recall(self, context, *, query, limit=3):
                recalls.append(query)
                return await vault.recall(context, query=query, limit=limit)

            async def read(self, context, path, *, revision=None):
                reads.append(path)
                return await vault.read(context, path, revision=revision)

        retrieval = VaultRetrieval(CountingReader(), resolve_sources=self.sources)
        vault.note_receipts = receipts
        with mock.patch.object(document_exposure, "_inherit", admitted), \
                document_exposure.document_turn(object(), self.actor, "run"):
            hits = await retrieval.recall(self.actor, " ".join(question), limit=20)
        self.assertEqual([hit["path"] for hit in hits], ["n0.md", "n1.md", "n2.md"])
        self.assertEqual(len(recalls), 3)
        self.assertLessEqual(len(reads), 3 * 8)
        self.assertEqual(sorted(exposed), ["n0.md", "n1.md", "n2.md"])

    async def require_unicode_lowercasing(self):
        """Skip on a PostgreSQL database whose full-text search lowercases only ASCII."""
        if self.engine.dialect.name != "postgresql":
            return
        async with self.engine.connect() as con:
            encoding = await con.scalar(sa.text(
                "SELECT pg_encoding_to_char(encoding) FROM pg_database "
                "WHERE datname = current_database()"))
            lowercases = encoding == "UTF8" and await con.scalar(sa.text(
                "SELECT to_tsvector('simple', :upper) = to_tsvector('simple', :lower)"),
                {"upper": "ÄΣ", "lower": "äσ"})
        if not lowercases:
            self.skipTest("PostgreSQL lowercases non-ASCII letters only in a UTF-8 database "
                          "whose LC_CTYPE is not C or POSIX")

    async def assert_words_are_lowercased_as_the_indexes_do(self, retrieval):
        await self.require_unicode_lowercasing()
        await self.add(self.actor, "strasse.md", "Die Straße ist gesperrt.")
        await self.add(self.actor, "odos.md", "Η οδός είναι κλειστή.")
        # All-caps Greek drops the accents and ends a word in a capital
        # sigma, which PostgreSQL lowercases to "σ", not to a final "ς".
        await self.add(self.actor, "odos-caps.md", "Η ΟΔΟΣ ΕΙΝΑΙ ΚΛΕΙΣΤΗ.")
        hits = await retrieval.recall(self.actor, "Welche STRAßE?")
        self.assertEqual([hit["path"] for hit in hits], ["strasse.md"])
        hits = await retrieval.recall(self.actor, "Ποια οδός;")
        self.assertEqual([hit["path"] for hit in hits], ["odos.md"])
        for question in ("Ποια οδος;", "ΠΟΙΑ ΟΔΟΣ;"):
            hits = await retrieval.recall(self.actor, question)
            self.assertEqual([hit["path"] for hit in hits], ["odos-caps.md"], question)

    async def test_words_are_lowercased_as_the_indexes_do(self):
        await self.assert_words_are_lowercased_as_the_indexes_do(self.retrieval(embed=None))
        # Lowercase text ends a word in "ς", all-caps text in a capital
        # sigma: native recall and explicit search find either spelling.
        await self.add(self.actor, "kosmos.md", "Ο κοσμος γυρίζει.")
        for query, path in (("Straße", "strasse.md"), ("οδός", "odos.md"),
                            ("οδος", "odos-caps.md"), ("ΟΔΟΣ", "odos-caps.md"),
                            ("κοσμος", "kosmos.md"), ("ΚΟΣΜΟΣ", "kosmos.md")):
            recalled = await self.vault.recall(self.actor, query=query)
            self.assertEqual([item["path"] for item in recalled], [path], query)
            found = await self.vault.search(self.actor, query=query + " ")
            self.assertEqual([item["path"] for item in found["hits"]], [path], query)
            page = await self.vault.search_page(self.actor, query=query, limit=5)
            self.assertEqual([item["path"] for item in page["hits"]], [path], query)
        found = await self.vault.search(self.actor, query="ΚΟΣΜΟΣ γυρίζει")
        self.assertEqual([item["path"] for item in found["hits"]], ["kosmos.md"])
        found = await self.vault.search(self.actor, query="κοσμος ΟΔΟΣ")
        self.assertEqual(found["hits"], [])
        # Python lowercases "İ" to "i" and a combining dot above; PostgreSQL
        # and FTS5 lowercase it to "i". Explicit search leaves lowercasing to
        # the database, as the note index does. (Recall terms are lowercased
        # in Python and miss these words, as in earlier previews.)
        await self.add(self.actor, "ferry.md", "Feribot İstanbul limanından kalkar.")
        await self.add(self.actor, "port.md", "İZMİR LİMANI AÇIK.")
        for query, path in (("İstanbul", "ferry.md"), ("istanbul", "ferry.md"),
                            ("İZMİR", "port.md"), ("İzmir", "port.md"), ("izmir", "port.md"),
                            ("İZMİR LİMANI", "port.md")):
            found = await self.vault.search(self.actor, query=query)
            self.assertEqual([item["path"] for item in found["hits"]], [path], query)
            page = await self.vault.search_page(self.actor, query=query, limit=5)
            self.assertEqual([item["path"] for item in page["hits"]], [path], query)

    async def test_single_space_adapter_lowercases_words_as_the_indexes_do(self):
        await self.assert_words_are_lowercased_as_the_indexes_do(self.single_space_retrieval())

    async def test_explicit_search_finds_words_written_as_in_the_note_on_every_database(self):
        # Whatever the database lowercases, a word spelled as in the note
        # matches it, and a word-final sigma matches in either lowercase
        # spelling. A PostgreSQL database with LC_CTYPE C keeps non-ASCII
        # capitals in its index and in the query alike.
        await self.add(self.actor, "ferry.md", "Feribot İstanbul limanından kalkar.")
        await self.add(self.actor, "port.md", "İZMİR LİMANI AÇIK.")
        await self.add(self.actor, "road.md", "Η ΟΔΟΣ ΕΙΝΑΙ ΚΛΕΙΣΤΗ.")
        await self.add(self.actor, "world.md", "Ο κοσμος γυρίζει.")
        for query, path in (("İstanbul", "ferry.md"), ("limanından İstanbul", "ferry.md"),
                            ("İZMİR", "port.md"), ("İZMİR LİMANI", "port.md"),
                            ("ΟΔΟΣ", "road.md"), ("ΟΔΟΣ ΚΛΕΙΣΤΗ.", "road.md"), ("κοσμος", "world.md"),
                            ("κοσμοσ", "world.md"), ("γυρίζει", "world.md")):
            found = await self.vault.search(self.actor, query=query)
            self.assertEqual([item["path"] for item in found["hits"]], [path], query)
            page = await self.vault.search_page(self.actor, query=query, limit=5)
            self.assertEqual([item["path"] for item in page["hits"]], [path], query)
        self.assertEqual((await self.vault.search(self.actor, query="İZMİR ΟΔΟΣ"))["hits"], [])

    async def test_explicit_search_reads_markup_in_the_query_as_the_note_index_does(self):
        # PostgreSQL parses an HTML tag or comment, such as a block marker, as
        # one token that may span whitespace and leaves it out of the note
        # index and of the query alike, so the words around it still find the
        # note, also with a word-final sigma in either lowercase spelling, and
        # the notes keep the order of earlier previews. FTS5 requires
        # every whitespace-separated piece of the query as a phrase, and a
        # piece without a word, such as "<!--", matches no note: on SQLite
        # only the queries without one find their note, as in earlier previews.
        await self.add(self.actor, "science.md",
                       "# Science\n<!-- block:intro -->\nAstronomy studies orbits.")
        await self.add(self.actor, "style.md", 'Use <span class="warn big">careful</span> wording.')
        await self.add(self.actor, "road.md", "# Roads\n<!-- block:roads -->\nΗ οδος είναι κλειστή.")
        await self.add(self.actor, "roads.md", "Η οδος, η οδος και η οδος είναι κλειστή.")
        postgres = self.engine.dialect.name == "postgresql"
        for query, paths, everywhere in (
                ('<span class="warn big">careful</span>', ["style.md"], True),
                ("<b>careful</b> wording", ["style.md"], False),
                ("<!-- block:intro --> Astronomy", ["science.md"], False),
                ("Astronomy <!-- block:intro -->", ["science.md"], False),
                ('<span class="warn">careful</span>', ["style.md"], False),
                ("<!-- block:roads --> οδοσ κλειστή", ["roads.md", "road.md"], False),
                # A repeated word ranks as one word, by its occurrences.
                ("<!-- block:roads --> οδοσ οδοσ", ["roads.md", "road.md"], False),
                ('<span title="ΚΟΣΜΟΣ ΟΛΟΣ">οδοσ</span> κλειστή', ["roads.md", "road.md"], False)):
            expected = paths if postgres or everywhere else []
            found = await self.vault.search(self.actor, query=query)
            self.assertEqual([item["path"] for item in found["hits"]], expected, query)
            page = await self.vault.search_page(self.actor, query=query, limit=5)
            self.assertEqual([item["path"] for item in page["hits"]], sorted(expected), query)

    async def test_initialize_warns_when_postgres_lowercases_unlike_python(self):
        if self.engine.dialect.name != "postgresql":
            self.skipTest("PostgreSQL text search configuration")
        # Recall lowercases its words in Python. A database whose LC_CTYPE is
        # C or POSIX lowercases only ASCII letters, and the C library of some
        # hosts, such as macOS, lowercases a few capitals unlike Python.
        # Either way initialize() completes and logs one warning.
        async with self.engine.connect() as con:
            ctype = await con.scalar(sa.text(
                "SELECT datctype FROM pg_database WHERE datname = current_database()"))
            divergent = []
            for capital in "ΎΏǅǈǋǲ":
                lowered = await con.scalar(sa.text(
                    "SELECT array_to_string(tsvector_to_array(to_tsvector('simple', :word)), ' ')"),
                    {"word": capital})
                if lowered != capital.lower():
                    divergent.append(capital)
        logger = "openagent_core.memory.vault.documents"
        if ctype in ("C", "POSIX") or divergent:
            with self.assertLogs(logger, "WARNING") as logs:
                await self.vault.initialize()
            self.assertEqual(len(logs.output), 1, logs.output)
            self.assertIn("LC_CTYPE" if ctype in ("C", "POSIX") else "differently from Python",
                          logs.output[0])
        else:
            with self.assertNoLogs(logger, "WARNING"):
                await self.vault.initialize()

    async def test_recall_without_grants_counts_passages_only_where_measured(self):
        self.assertEqual((await self.retrieval().recall(self.actor, "rivers")).diagnostics,
                         RecallDiagnostics(passages=0, embedded=0, unembedded=0))
        self.assertEqual((await self.retrieval(embed=None).recall(self.actor, "rivers")).diagnostics,
                         RecallDiagnostics())
        self.assertEqual((await self.single_space_retrieval().recall(self.actor, "rivers")).diagnostics,
                         RecallDiagnostics())

    async def test_query_is_embedded_only_when_an_authorized_passage_has_a_vector(self):
        await self.add(self.actor, "a.md", "Astronomy")

        async def hangs(texts):
            self.calls.append(texts)
            await asyncio.sleep(30)

        hits = await self.retrieval(embed=hangs, timeout=20).recall(self.actor, "astronomy")
        self.assertEqual(self.calls, [])
        self.assertEqual([hit["path"] for hit in hits], ["a.md"])
        self.assertEqual(hits.diagnostics, RecallDiagnostics(
            passages=1, embedded=0, unembedded=1, query_embedded=False, lexical=1, semantic=0))
        self.assertEqual(await self.retrieval().index(self.actor), 1)
        await self.add(self.actor, "b.md", "Rivers")
        hits = await self.retrieval().recall(self.actor, "orbit")
        self.assertEqual(self.calls[-1], ["orbit"])
        self.assertEqual(hits.diagnostics, RecallDiagnostics(
            passages=2, embedded=1, unembedded=1, query_embedded=True, lexical=0, semantic=1))
        # A vector outside this recall's grants does not count.
        self.refs.pop(0)
        self.calls.clear()
        hits = await self.retrieval().recall(self.actor, "rivers")
        self.assertEqual(self.calls, [])
        self.assertEqual([hit["path"] for hit in hits], ["b.md"])
        self.assertEqual((hits.diagnostics.passages, hits.diagnostics.embedded), (1, 0))
        lexical = await self.retrieval(embed=None).recall(self.actor, "rivers")
        self.assertEqual(lexical.diagnostics, RecallDiagnostics(lexical=1))
        portable = await self.single_space_retrieval().recall(self.actor, "rivers")
        self.assertEqual(portable.diagnostics, RecallDiagnostics(lexical=1))
        self.refs.clear()
        self.assertEqual((await self.retrieval().recall(self.actor, "rivers")).diagnostics,
                         RecallDiagnostics(passages=0, embedded=0, unembedded=0))

    async def test_optional_pgvector_path_and_bounded_portable_fallback(self):
        await self.add(self.actor, "guide.md", "Astronomy")
        retrieval = self.retrieval(scan_limit=0)
        self.assertEqual(await retrieval.index(self.actor), 1)
        has_vector = False
        if self.engine.dialect.name == "postgresql":
            async with self.engine.connect() as con:
                has_vector = await con.scalar(sa.text(
                    "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname='vector')"))
        self.assertEqual(bool(await retrieval.recall(self.actor, "orbit")), has_vector)
        self.assertTrue(await retrieval.recall(self.actor, "astronomy"))

    async def test_generic_postgres_plan_never_reads_other_tenants_matches(self):
        if self.engine.dialect.name != "postgresql":
            self.skipTest("PostgreSQL plan cache")
        # Another tenant holds many passages with the query words. A pooled
        # connection soon reuses a generic plan for the constant statement
        # text, which knows neither the grants nor the words. Whether such a
        # plan starts from the full-text index over every tenant's matches
        # depends on table statistics, so the statement must not offer that
        # path at all: it has no text-search predicate, and its generic plan
        # uses no full-text index and returns the same passages.
        common = " ".join(words("shared", 4))
        other = uuid4().hex
        async with self.engine.begin() as con:
            await con.execute(sa.text(
                "INSERT INTO oa_vault_notes(tenant, agent, space, path, revision, title, content) "
                "SELECT :tenant, 'reader', 'private', 'other' || i || '.md', 1, 'Other', :text "
                "FROM generate_series(1, 20000) AS i"), {"tenant": other, "text": common})
            await con.execute(sa.text(
                "INSERT INTO oa_vault_passages(note_id, revision, ordinal, block_id, title, "
                "excerpt, search_text) SELECT id, 1, 0, 'body', 'Other', :text, :text "
                "FROM oa_vault_notes WHERE tenant=:tenant"), {"tenant": other, "text": common})
            await con.execute(sa.text("ANALYZE oa_vault_notes"))
            await con.execute(sa.text("ANALYZE oa_vault_passages"))
        await self.add(self.actor, "mine.md", common)
        statements = []

        def capture(_connection, _cursor, statement, parameters, _context, _many):
            if "jsonb_to_recordset" in statement and "lexeme" in statement:
                statements.append((statement, parameters))

        sa.event.listen(self.engine.sync_engine, "before_cursor_execute", capture)
        try:
            hits = await self.retrieval(embed=None).recall(self.actor, common)
        finally:
            sa.event.remove(self.engine.sync_engine, "before_cursor_execute", capture)
        self.assertEqual([hit["path"] for hit in hits], ["mine.md"])
        [(statement, parameters)] = statements
        self.assertNotIn("@@", statement)
        # PREPARE takes PostgreSQL's $n placeholders. asyncpg already uses
        # these, while psycopg emits named pyformat parameters.
        if isinstance(parameters, dict):
            statement = statement % {
                key: f"${index}" for index, key in enumerate(parameters, 1)
            }
            parameters = tuple(parameters.values())
        arguments = ", ".join(str(value) if isinstance(value, int)
                              else "'" + str(value).replace("'", "''") + "'" for value in parameters)

        def reads(node):
            """Each table the plan reads, in order, with the index it uses."""
            children = node.get("Plans", ())
            if node["Node Type"] == "Bitmap Heap Scan":
                yield node["Relation Name"], children[0].get("Index Name")
                return
            if "Relation Name" in node:
                yield node["Relation Name"], node.get("Index Name")
            for child in children:
                yield from reads(child)

        # The generic plan does the same work as a custom one: it reads the
        # same tables, in the same order, through the same keys, starting from
        # the grants. How it joins the small intermediate results may differ.
        plans, paths = {}, {}
        for mode in ("force_custom_plan", "force_generic_plan"):
            async with self.engine.connect() as con:
                await con.exec_driver_sql(f"SET LOCAL plan_cache_mode = {mode}")
                await con.exec_driver_sql("PREPARE oa_lexical_probe AS " + statement)
                try:
                    plan = (await con.exec_driver_sql(
                        f"EXPLAIN (FORMAT JSON) EXECUTE oa_lexical_probe({arguments})")).scalar()
                    rows = (await con.exec_driver_sql(
                        f"EXECUTE oa_lexical_probe({arguments})")).mappings().all()
                finally:
                    await con.exec_driver_sql("DEALLOCATE oa_lexical_probe")
            plan = json.loads(plan) if isinstance(plan, str) else plan
            plans[mode] = list(reads(plan[0]["Plan"]))
            paths[mode] = [row["path"] for row in rows]
        self.assertEqual(plans["force_generic_plan"], plans["force_custom_plan"])
        self.assertEqual(plans["force_generic_plan"][:2], [
            ("oa_vault_notes", "oa_vault_notes_tenant_agent_space_path_key"),
            ("oa_vault_passages", "oa_vault_passages_note_id_ordinal_key")])
        self.assertNotIn(None, {index for _, index in plans["force_generic_plan"]})
        self.assertEqual(paths, {"force_custom_plan": ["mine.md"], "force_generic_plan": ["mine.md"]})

    async def stored_lexemes(self, path):
        """Whether each passage of ``path`` stores the lexemes of its normalized text."""
        async with self.engine.connect() as con:
            return (await con.execute(sa.text(
                "SELECT p.lexemes IS NOT NULL, "
                "p.lexemes = to_tsvector('simple', translate(p.search_text, 'ς', 'σ')) "
                "FROM oa_vault_passages p JOIN oa_vault_notes n ON n.id=p.note_id "
                "WHERE n.tenant=:tenant AND n.path=:path ORDER BY p.ordinal"),
                {"tenant": self.actor.tenant_id, "path": path})).all()

    async def test_postgres_ranking_reads_the_lexemes_stored_with_each_passage(self):
        if self.engine.dialect.name != "postgresql":
            self.skipTest("PostgreSQL passage lexemes")
        await self.require_unicode_lowercasing()
        # The statement that writes a passage stores its lexemes, from text
        # normalized like the query terms, and ranking reads them instead of
        # parsing every authorized passage again.
        await self.add(self.actor, "a.md", "Η ΟΔΟΣ ΕΙΝΑΙ ΚΛΕΙΣΤΗ.")
        await self.add(self.actor, "b.md", "Die Straße ist gesperrt.")
        self.assertEqual(await self.stored_lexemes("a.md"), [(True, True)])
        retrieval = self.retrieval(embed=None)
        mine = {"tenant": self.actor.tenant_id}
        async with self.engine.begin() as con:
            await con.execute(sa.text(
                "UPDATE oa_vault_passages SET lexemes=to_tsvector('simple', 'heliograph') "
                "WHERE note_id=(SELECT id FROM oa_vault_notes WHERE tenant=:tenant AND path='a.md')"),
                mine)
        self.assertEqual([hit["path"] for hit in await retrieval.recall(self.actor, "heliograph")],
                         ["a.md"])
        self.assertEqual(await retrieval.recall(self.actor, "οδος"), [])
        # Passages that an earlier version wrote without lexemes rank from
        # their text until initialize() stores them.
        async with self.engine.begin() as con:
            await con.execute(sa.text(
                "UPDATE oa_vault_passages SET lexemes=NULL WHERE note_id IN "
                "(SELECT id FROM oa_vault_notes WHERE tenant=:tenant)"), mine)
        self.assertEqual([hit["path"] for hit in await retrieval.recall(self.actor, "ΟΔΟΣ")], ["a.md"])
        self.assertEqual([hit["path"] for hit in await retrieval.recall(self.actor, "straße")],
                         ["b.md"])
        await self.vault.initialize()
        self.assertEqual(await self.stored_lexemes("a.md"), [(True, True)])
        self.assertEqual(await self.stored_lexemes("b.md"), [(True, True)])

    async def test_initialize_upgrades_postgres_passages_of_earlier_versions(self):
        if self.engine.dialect.name != "postgresql":
            self.skipTest("PostgreSQL passage lexemes")
        await self.require_unicode_lowercasing()
        # Earlier versions stored no lexemes and created an expression GIN
        # index on the passage text, which no statement reads and every
        # passage write maintained.
        await self.add(self.actor, "a.md", "Η ΟΔΟΣ ΕΙΝΑΙ ΚΛΕΙΣΤΗ.")
        async with self.engine.begin() as con:
            await con.execute(sa.text("ALTER TABLE oa_vault_passages DROP COLUMN IF EXISTS lexemes"))
            await con.execute(sa.text(
                "CREATE INDEX IF NOT EXISTS oa_vault_passage_search ON oa_vault_passages "
                "USING GIN (to_tsvector('simple', search_text))"))
        await self.vault.initialize()
        await self.vault.initialize()
        async with self.engine.connect() as con:
            indexes = set((await con.execute(sa.text(
                "SELECT indexname FROM pg_indexes WHERE tablename='oa_vault_passages'"))).scalars())
        self.assertNotIn("oa_vault_passage_search", indexes)
        self.assertEqual(await self.stored_lexemes("a.md"), [(True, True)])
        hits = await self.retrieval(embed=None).recall(self.actor, "Ποια οδος;")
        self.assertEqual([hit["path"] for hit in hits], ["a.md"])

    async def test_concurrent_initialize_adds_the_lexemes_column_once(self):
        if self.engine.dialect.name != "postgresql":
            self.skipTest("PostgreSQL passage lexemes")
        # Without the index of earlier versions, which an operator may have
        # dropped beforehand, nothing makes concurrent initializers wait for
        # each other before they look for the column. Hold all four on their
        # ALTER TABLE until each has found the column missing.
        await self.add(self.actor, "a.md", "Lighthouse keeper")
        async with self.engine.begin() as con:
            await con.execute(sa.text("DROP INDEX IF EXISTS oa_vault_passage_search"))
            await con.execute(sa.text("ALTER TABLE oa_vault_passages DROP COLUMN IF EXISTS lexemes"))
        # Gate the ALTER before PostgreSQL sees it. A queued exclusive
        # lock can otherwise block the other connections' column inspection.
        barrier = asyncio.Barrier(4)
        attempts = []

        def synchronize(connection, _cursor, statement, _parameters, _context, _many):
            if statement.startswith("ALTER TABLE oa_vault_passages") and "lexemes" in statement:
                attempts.append(connection)
                connection.connection.dbapi_connection.run_async(lambda _: barrier.wait())

        sa.event.listen(self.engine.sync_engine, "before_cursor_execute", synchronize)
        try:
            async with asyncio.timeout(20), asyncio.TaskGroup() as group:
                for _ in range(barrier.parties):
                    group.create_task(self.vault.initialize())
        finally:
            sa.event.remove(self.engine.sync_engine, "before_cursor_execute", synchronize)
        self.assertEqual(len(set(attempts)), barrier.parties)
        self.assertEqual(await self.stored_lexemes("a.md"), [(True, True)])
        hits = await self.retrieval(embed=None).recall(self.actor, "lighthouse")
        self.assertEqual([hit["path"] for hit in hits], ["a.md"])

    async def test_sqlite_ranking_reads_the_grants_once_per_recall(self):
        if self.engine.dialect.name != "sqlite":
            self.skipTest("SQLite statement plan")
        # Another tenant holds many more passages with the query word, which
        # FTS5 returns along with the granted ones. Joining every match to
        # the grants must not read all grants again for each match, so a
        # recall over ten times the grants does about the same work.
        other = uuid4().hex
        async with self.engine.begin() as con:
            for tenant, prefix, count in ((other, "other", 1500), (self.actor.tenant_id, "mine", 300)):
                for index in range(count):
                    note = await con.scalar(sa.text(
                        "INSERT INTO oa_vault_notes(tenant, agent, space, path, revision, title, "
                        "content) VALUES (:tenant, 'reader', 'private', :path, 1, 'T', 'Lighthouse') "
                        "RETURNING id"), {"tenant": tenant, "path": f"{prefix}{index}.md"})
                    await con.execute(sa.text(
                        "INSERT INTO oa_vault_passages(note_id, revision, ordinal, block_id, title, "
                        "excerpt, search_text) VALUES (:note, 1, 0, 'body', 'T', :text, :text)"),
                        {"note": note, "text": f"Lighthouse keeper {index}"})
        grants = [VaultSource("reader", "private", f"mine{index}.md", 1) for index in range(300)]
        async with self.engine.connect() as con:
            driver = (await con.get_raw_connection()).driver_connection
        work = []

        def step():
            work[-1] += 1
            return 0

        retrieval = self.retrieval(embed=None)
        for count in (30, 300):
            self.refs = grants[:count]
            work.append(0)
            await driver.set_progress_handler(step, 100)
            try:
                hits = await retrieval.recall(self.actor, "lighthouse", limit=5)
            finally:
                await driver.set_progress_handler(None, 0)
            self.assertEqual(len(hits), 5)
        self.assertLess(work[1], 3 * work[0], work)


@unittest.skipUnless(os.getenv("OPENAGENT_TEST_POSTGRES_URL"), "requires dedicated test PostgreSQL")
class PostgresPassageRetrieval(PassageRetrieval):
    url = os.getenv("OPENAGENT_TEST_POSTGRES_URL")


class RecallTerms(unittest.TestCase):
    def test_candidates_alternate_between_both_ends_of_the_query(self):
        query = words("word", 80)
        alternating = [term for pair in zip(query, reversed(query)) for term in pair]
        self.assertEqual(recall_terms(" ".join(query)), alternating[:12])
        self.assertEqual(recall_terms(" ".join(query), 64), alternating[:64])
        self.assertEqual(recall_terms("orbit orbit lunar orbit", 64), ["orbit", "lunar"])

    def test_words_are_lowercased_without_case_folding_except_the_final_sigma(self):
        self.assertEqual(recall_terms("STRAßE Straße"), ["straße"])
        self.assertEqual(recall_terms("Η οδός είναι κλειστή"), ["οδόσ", "κλειστή", "είναι"])
        self.assertEqual(recall_terms("ΟΔΟΣ οδος οδοσ"), ["οδοσ"])
        self.assertEqual(lexical_form("ΣΑΣ σας Straße"), "σασ σασ straße")

    def test_function_words_of_supported_languages_are_not_terms(self):
        questions = {
            "What happens if the invoice for March does not arrive?":
                {"happens", "invoice", "march", "arrive"},
            "Che cosa succede se il pagamento di marzo non arriva?":
                {"succede", "pagamento", "marzo", "arriva"},
            "¿Qué pasa si la factura de marzo no llega?": {"pasa", "factura", "marzo", "llega"},
            "Que se passe-t-il si la facture de mars n'arrive pas ?":
                {"passe", "facture", "mars", "arrive"},
            "Was passiert, wenn meine Rechnung für März und April nicht ankommt?":
                {"passiert", "rechnung", "märz", "april", "ankommt"},
            "Ich glaube, daß ich zahlen muß.": {"glaube", "zahlen"},
            "O que acontece se a fatura de março não chegar?":
                {"acontece", "fatura", "março", "chegar"},
        }
        for question, expected in questions.items():
            with self.subTest(question=question):
                self.assertEqual(set(recall_terms(question)), expected)

    def test_words_with_content_meaning_in_another_language_remain_terms(self):
        questions = {
            "Can my son use the Plus plan?": {"son", "use", "plus", "plan"},
            "What about the EU?": {"eu"},
            "SIM?": {"sim"},
            "How do I pour it?": {"pour"},
            "Does the MIT license apply?": {"mit", "license", "apply"},
            "Can the app die on startup?": {"app", "die", "startup"},
            "Pago por mes o por año?": {"pago", "mes", "año"},
            "Tengo tres cuentas": {"tres", "cuentas"},
            "Lo stato del rimborso?": {"stato", "rimborso"},
            "Where is the quest log?": {"quest", "log"},
        }
        for question, expected in questions.items():
            with self.subTest(question=question):
                self.assertEqual(set(recall_terms(question)), expected)
