"""Persistence contract for a host-owned, revisioned Markdown vault."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterable, Mapping
from pathlib import PurePosixPath
import re
import sys
from typing import Any, Protocol

from ...contracts import Authorizer, ExecutionContext, ResourceRef, require_authorized
from ...dream_evidence import is_document_dream
from ...runtime import current_run_id, current_runtime


class RevisionConflict(ValueError):
    """The writer's observed version is no longer current."""


class DocumentVault(Protocol):
    """A scoped vault and its immutable revision receipts.

    The host selects spaces using verified execution contexts. A revision
    receipt must become unreadable when that revision is erased.
    """

    @property
    def authorizer(self) -> Authorizer: ...

    @property
    def dream_queue(self) -> Any: ...

    async def resolve_space(self, context: ExecutionContext) -> str: ...
    async def read(self, context, path, *, revision=None): ...
    async def contains(self, context, path): ...
    async def is_current_revision(self, context, path, revision): ...
    async def write(
        self, context, path, content, *, expected_revision, before_commit=None
    ): ...
    async def delete(self, context, path, *, expected_revision, before_commit=None): ...
    async def forget(self, context, path, *, expected_revision): ...
    async def list_notes(self, context, *, after=None, limit=50): ...
    async def search(self, context, *, query, limit=20): ...
    async def search_page(self, context, *, query, limit=20, after=None): ...
    async def recall(self, context, *, query, limit=3): ...
    async def backlinks(self, context, path, *, after=None, limit=50): ...
    async def history(self, context, path, *, before=None, limit=50): ...
    async def maintenance_sample(self, context): ...
    async def note_receipts(
        self, scope: Mapping[str, str], keys: Iterable[tuple[str, int]]
    ) -> tuple[str, ...]: ...
    async def resolve_note_receipts(
        self,
        scope: Mapping[str, str],
        tokens: Iterable[str],
    ) -> tuple[tuple[str, int], ...]: ...


def resolve_document_vault(lookup: Callable[[object], Any]) -> DocumentVault | None:
    vault = lookup(DocumentVault)
    if vault is not None:
        return vault
    # Older hosts registered the concrete SQL type. If they did, the module
    # defining that type is already loaded.
    sql_module = sys.modules.get(f"{__package__}.documents")
    return lookup(sql_module.SqlDocumentVault) if sql_module is not None else None


def note_path(value: str, *, allow_generated=False) -> str:
    if allow_generated and value == "llms.txt":
        return value
    if (
        not isinstance(value, str)
        or len(value.encode()) > 700
        or "\\" in value
        or ":" in value
        or "\0" in value
        or PurePosixPath(value).suffix.lower() != ".md"
        or any(not part or part.startswith(".") for part in value.split("/"))
    ):
        raise ValueError("Expected a relative Markdown note path")
    return value


async def resolve_document_scope(
    context: ExecutionContext,
    resolve_space: Callable[[ExecutionContext], Awaitable[str]],
) -> dict[str, str]:
    from .document_jobs import check_dream_space

    if not isinstance(context, ExecutionContext):
        raise TypeError("A verified execution context is required")
    space = await resolve_space(context)
    fields = {"tenant": context.tenant_id, "agent": context.agent_id, "space": space}
    if any(
        not isinstance(value, str) or not value or len(value.encode()) > 200
        for value in fields.values()
    ):
        raise ValueError("Invalid vault space identity")
    check_dream_space(context, fields)
    return fields


async def document_scope(
    context: ExecutionContext,
    action: str,
    authorizer: Authorizer,
    resolve_space: Callable[[ExecutionContext], Awaitable[str]],
) -> dict[str, str]:
    fields = await resolve_document_scope(context, resolve_space)
    target = ResourceRef("vault-space", context.tenant_id, fields["space"])
    if is_document_dream(context):
        runtime = current_runtime()
        if (
            runtime is None
            or not current_run_id()
            or not context.deferred
            or not context.delegation_id
        ):
            raise PermissionError("A live delegated dream run is required")
        await runtime.authorize(
            context, "memory.dream", target, audience=context.audience
        )
    await require_authorized(
        authorizer, context, action, target, audience=(context.initiator,)
    )
    await require_authorized(
        authorizer, context, "memory.publish", target, audience=context.audience
    )
    return fields


def dream_enrollment_check(vault):
    queue = getattr(vault, "dream_queue", None)
    return getattr(queue, "require_enrollment", None)


async def require_dream_run_enrollment(runtime, context):
    vault = resolve_document_vault(runtime.service)
    check = dream_enrollment_check(vault)
    if check is not None:
        from .document_jobs import check_dream_space

        scope = {
            "tenant": context.tenant_id,
            "agent": context.agent_id,
            "space": await vault.resolve_space(context),
        }
        check_dream_space(context, scope)
        await check(scope)


# Function words and conversational glue in English, Italian, Spanish,
# French, German and Portuguese. They occur in nearly every passage of their
# language, so as recall terms they only reward long text. Words that are
# also common content words, numbers or acronyms in one of these languages
# stay terms, such as "son", "plus", "car", "die", "pour", "mes", "tres",
# "stato", "sim", "eu", "mit" and "os".
# Entries are lowercase; single characters are never terms.
_FUNCTION_WORDS = frozenset("""
    about after all also am an and any are as at be been before being both but
    by can could did do does doing done each either for from had has have
    having he her here hers him his how if in into is it its itself just me
    more most much my myself neither no nor not now of on only or other our
    ours own same she should since so some such than that the their theirs them
    then there these they this those though through to too until us very was we
    were what whatever when where whether which while who whom whose why will
    with within without would yet you your yours yourself please tell hello hi
    hey thank thanks dear regards don doesn didn isn aren wasn weren hasn haven
    hadn couldn shouldn wouldn ve re ll im

    il lo la gli le un uno una di da in con su per tra fra del dello della dei
    degli delle al allo alla agli alle dal dallo dalla dai dagli dalle nel
    nello nella nei negli nelle sul sullo sulla sui sugli sulle dell all dall
    nell sull io tu lui noi voi loro mi ti vi si ne ce mio mia miei mie tuo tua
    tuoi tue suo sua suoi sue nostro nostra nostri nostre vostro vostra vostri
    vostre questo questa questi queste quello quella quelli quelle quel che chi
    cui non ma se perché perche anche ancora già gia più piu molto poi però
    pero oppure come dove quando quale quali quanto quanta quanti quante cosa
    sono siamo siete ero erano essere stata ho hai ha abbiamo avete hanno avere
    posso puoi può puo possiamo vorrei voglio sapere ciao salve buongiorno
    buonasera grazie

    el los las unos unas de del al en con por para sobre entre hasta desde ni
    que qué quien quién quienes cual cuál cuales cuáles cuando cuándo donde
    dónde como cómo porque porqué cuanto cuánto pero mas más muy ya también
    tambien aunque sí yo tú él ella ellos ellas usted ustedes nosotros nosotras
    vosotros nos le les mis tus su sus nuestro nuestra nuestros nuestras
    vuestro vuestra esta esto estos estas ese esa eso esos esas aquel aquella
    es eres somos está están estoy estás estaba fue ser estar he hemos han
    haber tengo tiene tienen puedo puede pueden quiero quisiera hola gracias
    saludos

    les une des du au aux dans sous avec sans chez vers et ou où mais donc qu
    qui quoi quel quelle quels quelles dont pourquoi quand combien ce cet cette
    ces ça ca cela ceci elle ils elles on nous vous je moi toi leur leurs mon
    ma ta tes sa ses notre votre vos ne pas très aussi déjà deja suis sont
    sommes êtes etes était etait être etre avons avez ont avoir peux peut
    pouvez puis veux voudrais bonjour bonsoir merci salut svp

    der das dem des ein eine einen einem einer eines und oder aber denn doch
    sondern dass daß ob wenn weil als wie was wo wer wen wem wann warum wieso
    welche welcher welches welchen nicht kein keine keinen keinem keiner ist
    sind bist sein seid waren wird werden wurde wurden habe haben hast hatte
    kann können kannst könnte muss muß müssen soll sollte möchte ich du er sie es
    wir ihr mich mir dich dir euch sich ihm ihn ihnen mein meine meinen meinem
    meiner dein deine seine ihre unser unsere von zu zum zur auf aus bei nach
    für über unter vor um bis durch gegen ohne seit noch nur schon sehr hier
    dort ja nein bitte danke hallo

    um uma uns umas do das no na ao aos às quem quais onde pelo pela pelos
    pelas com sem até mais muito já não nao ele eles você voce vocês voces nós
    lhe lhes meu minha meus minhas teu seu sua seus suas nosso nossa nossos
    nossas isto essa isso aquele aquilo são sao sou estão estao tem têm tenho
    ter pode podem quero gostaria olá ola obrigado obrigada oi
""".split())


def lexical_form(text: str) -> str:
    """Lowercase ``text`` the way the vault compares full-text words.

    Lowercase rather than case-fold: PostgreSQL's 'simple' configuration and
    SQLite FTS5 keep "ß", so folding it to "ss" would leave German words
    without a match. The Greek final sigma is the exception. Lowercase text
    keeps "ς", but PostgreSQL lowercases a capital "Σ" to "σ" in every
    position, so an all-caps word would never match its lowercase spelling.
    Every final "ς" becomes "σ" on both sides, as FTS5 folds it, and the
    PostgreSQL passage lexemes are derived from text normalized the same way.
    """
    return text.lower().replace("ς", "σ")


def recall_terms(query: str, limit: int = 12) -> list[str]:
    """Return up to ``limit`` distinct query words, alternating between both ends."""
    # Bound work even for an unstructured prompt. Questions on either end
    # remain eligible when the host has no dedicated query selector.
    sample = query if len(query) <= 8192 else query[:4096] + " " + query[-4096:]
    words = re.findall(r"[^\W_]+", lexical_form(sample))
    # Single-character tokens still work through explicit vault search.
    words = [w for w in words if 2 <= len(w) <= 64 and w not in _FUNCTION_WORDS]
    # Alternate ends to keep both subject and trailing question in the term
    # budget. Exact terms are always bound parameters, never FTS operators.
    terms = []
    for left, right in zip(words, reversed(words)):
        for term in (left, right):
            if term not in terms and len(terms) < limit:
                terms.append(term)
        if len(terms) == limit:
            break
    return terms
