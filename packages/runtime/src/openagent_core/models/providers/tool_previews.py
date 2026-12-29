"""How many tool images a conversation keeps sending to the model.

A tool's image is replayed on every later call of the run and of the session.
The model works from the latest ones; an old screenshot shows a state that no
longer exists, at the price of a new one.
"""
from __future__ import annotations

from typing import Any, Sequence

TOOL_PREVIEW_NOTICE = "Take note of the following content"
KEPT_PREVIEWS = 4
MOST_PREVIEWS = 2 * KEPT_PREVIEWS - 1


def is_tool_preview(role: Any, content: Any) -> bool:
    return role == "user" and isinstance(content, str) and content.startswith(TOOL_PREVIEW_NOTICE)


def limit_tool_previews(messages: Sequence[Any]) -> None:
    """Detach the images of all but the last few tool previews, in place.

    They leave in groups: removing one at every step would change the start of
    the prompt each time, and the provider's prefix cache with it. The group
    depends only on how many previews the conversation has had, so history read
    back from storage gives the same prompt as the live run.
    """
    previews = [message for message in messages if is_tool_preview(message.role, message.content)]
    for message in previews[:max(0, len(previews) // KEPT_PREVIEWS - 1) * KEPT_PREVIEWS]:
        if message.images:
            message.content = (f"{message.content} [{len(message.images)} image(s) from this earlier step are no "
                               "longer attached. Call the tool again to see the current state.]")
            message.images = None
