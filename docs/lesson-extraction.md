# Extracting a lesson for review

Install the Core ephemeral extra. The host selects a provider and supplies a verified
operation context, a situation and an independently verified action. Redact evidence
before sending it to the selected provider. Keep the action separate from the request.

~~~python
from openagent_core.lesson_extraction import LessonEvidence, extract_lesson

result = await extract_lesson(
    provider, context,
    LessonEvidence(situation="The list is too long to display.", action="Use paginated reads."),
    known=["Show a summary before expanding details."],
)
~~~

An optional focus narrows a multi-topic action. The input limits are 4,000 characters
for the situation, 8,000 for the action, 1,200 for focus and eight authorized references
of at most 2,400 characters each. Invalid inputs fail before inference.

The call runs one [ephemeral turn](ephemeral-tool-turns.md) without a tool catalog,
session or memory access. The result carries provider usage and either a proposal
(title, situation, procedure and limits) or no proposal. A procedure that matches
an entire reference or a complete paragraph after Unicode, case and punctuation
normalization is suppressed. Malformed output raises
`ValueError`. Tool calls fail at the turn boundary. The proposal is untrusted.
The host must validate privacy, provenance and eligibility again before human review.
Publication, revocation, retries and provider metering remain host decisions.
