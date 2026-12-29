"""Project an attested final message using already authorized output media."""
from .content_parts import _append_text, parse_response_content
from ..memory.artifacts import public_attachment_ref
from ..result_attribution import attribution_metadata, attribution_suffix, stored_attribution_metadata
from ..responses import ResponsePolicy, validate_block

_UNAVAILABLE = "An attachment is unavailable: no authorized file publisher could deliver it."


def _finish(text, parts, refs, unavailable, attributions=(), *, structured_result_attributions=False):
    if unavailable:
        note = ("\n\n" if text else "") + _UNAVAILABLE
        _append_text(parts, note)
        text += note
    metadata = {}
    if attributions and (text or refs):
        suffix = attribution_suffix(attributions, after_text=bool(text))
        _append_text(parts, suffix)
        text += suffix
        metadata = attribution_metadata(attributions, structured=structured_result_attributions)
    return {"text": text, "parts": parts, "attachments": refs, **metadata}


def canonical_final_answer(text, attachments=(), *, unavailable=False, attributions=(),
                           structured_result_attributions=False):
    """Compatibility for legacy messages without ordered authored parts."""
    text = parse_response_content(text, allow_inline_ui=False).text
    refs = [public_attachment_ref(ref) for ref in attachments]
    parts = [{"kind": "text", "text": text}] if text else []
    parts.extend({"kind": "attachment", "attachment": ref} for ref in refs)
    return _finish(text, parts, refs, unavailable, attributions,
                   structured_result_attributions=structured_result_attributions)


def project_final_answer(answer, *, parts=(), attachments=(), attachment_bindings=(),
                         verified_views=(), policy=None, attributions=(), structured_result_attributions=False):
    """Only exact authored markers can select independently authorized references.

    Aggregate parts/attachments are accepted for API compatibility. They may
    contain input media or intermediate tool previews and never confer rights.
    """
    if not isinstance(answer, dict) or not isinstance(answer.get("text"), str):
        return None
    # Older callers already supplied verified views before portable blocks existed.
    policy = policy or ResponsePolicy(frozenset({"ui_block"}))
    parsed = parse_response_content(answer["text"], allow_inline_ui=bool(verified_views),
                                    allow_blocks=True, policy=policy)
    result, refs = [], []
    unavailable = False
    for part in parsed.parts:
        kind = part["kind"]
        if kind == "text":
            _append_text(result, part["text"])
        elif kind == "ui_block":
            result.append(part)
        elif kind == "ui_view":
            if any(v.get("view_id") == part["view_id"] and v.get("revision") == part["revision"]
                   for v in verified_views):
                result.append(part)
        elif kind == "attachment":
            marker = part["attachment"]
            ref = next((ref for source, ref in attachment_bindings
                        if source.get("type") == marker.get("type")
                        and source.get("path") == marker.get("path")), None)
            clean = public_attachment_ref(ref) if ref else None
            if not clean or not policy.permits(clean.get("type") or clean.get("kind") or marker["type"]):
                unavailable = True
            elif clean not in refs:
                refs.append(clean)
                result.append({"kind": kind, "attachment": clean})
    return _finish(parsed.text, result, refs, unavailable, attributions,
                   structured_result_attributions=structured_result_attributions)


def reauthorize_answer(answer, selected, *, unavailable, policy, verified_views=()):
    """Refresh refs without reinterpreting fallback text as a new output."""
    metadata = stored_attribution_metadata(answer)
    ordered = answer.get("parts")
    if not isinstance(ordered, (tuple, list)) or not ordered or len(ordered) > 512:
        return {**canonical_final_answer(answer["text"], selected, unavailable=unavailable), **metadata}
    result, refs, visible = [], [], []
    by_id = {r["artifact_id"]: public_attachment_ref(r) for r in selected if r.get("artifact_id")}
    for part in ordered:
        if not isinstance(part, dict):
            continue
        kind = part.get("kind")
        if kind == "text" and isinstance(part.get("text"), str):
            _append_text(result, part["text"])
            visible.append(part["text"])
        elif kind == "attachment" and isinstance(part.get("attachment"), dict):
            ref = by_id.get(part["attachment"].get("artifact_id"))
            if ref and ref not in refs:
                result.append({"kind": kind, "attachment": ref})
                refs.append(ref)
        elif kind == "ui_view" and policy.permits("ui_view") and part in verified_views:
            result.append(part)
        elif kind == "ui_block":
            block = validate_block(part.get("block"))
            if block:
                visible.append(block["fallback"])
                safe = validate_block(block, policy)
                if safe:
                    result.append({"kind": kind, "block": safe})
                else:
                    _append_text(result, block["fallback"])
    if "".join(visible).strip() != answer["text"].strip() or len(refs) != len(selected):
        return {**canonical_final_answer(answer["text"], selected, unavailable=unavailable), **metadata}
    return {**_finish(answer["text"], result, refs, unavailable), **metadata}
