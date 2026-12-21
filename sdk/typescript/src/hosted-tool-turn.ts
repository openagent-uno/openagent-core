/** In-process execution for hosts that already own session storage and admission.
 * The model sees schemas, never authority. Only the host can supply capabilities,
 * receipts, context invalidation or a terminal answer. */
export interface HostedCall {
  id: string;
  name: string;
  args: Record<string, unknown>;
}
export type HostedInput<File> = {role: 'user'; text: string; attachments?: File[]};
export type HostedMessage<File> =
  | HostedInput<File>
  | {role: 'assistant'; text: string | null; toolCalls: HostedCall[]}
  | {role: 'tool'; toolName: string; toolCallId: string; result: string; isError: boolean};

export interface HostedReceipt<File> {
  result: string;
  isError: boolean;
  attachments?: File[];
  /** A successful write can invalidate earlier evidence and the unexecuted batch. */
  replaceContext?: HostedInput<File>[];
  finalReply?: string;
}

export type HostedToolChoice = 'required' | {tool: string};
export interface HostedStep<File, Spec> {
  system: string;
  messages: HostedMessage<File>[];
  tools: Spec[];
  toolChoice?: HostedToolChoice;
  signal?: AbortSignal;
}

export interface HostedTurnOptions<File, Spec extends {name: string}, Usage> {
  request: HostedInput<File>;
  history?: readonly HostedMessage<File>[];
  maxSteps: number;
  maxCalls?: number;
  signal?: AbortSignal;
  firstChoice?: HostedToolChoice;
  /** A fresh snapshot per inference. Hosts can expose a subset of a deferred catalog. */
  prepare(step: number): {system: string; tools: Spec[]; allowedNames?: ReadonlySet<string>};
  complete(step: HostedStep<File, Spec>, emit?: (delta: string) => void):
    Promise<{text: string | null; toolCalls: HostedCall[]; usage?: Usage}>;
  unsupportedChoice?(error: unknown): boolean;
  onUsage?(usage: Usage): void;
  onText?(delta: string): void;
  /** Recheck live authority at dispatch, including each sub-operation. Never retried. */
  invoke(call: HostedCall, signal?: AbortSignal): Promise<HostedReceipt<File>>;
  toolFailure?(error: unknown, call: HostedCall): string;
  evidence?(files: File[]): HostedInput<File>;
  compact?: {maxBytes: number; keep: number; replace(result: string): string};
}
export interface HostedTurnResult {
  reason: 'answer' | 'receipt' | 'limit';
  text: string | null;
  steps: number;
  calls: {call: HostedCall; dispatched: boolean; error?: string}[];
}

function compactResults<F>(
  messages: HostedMessage<F>[],
  options: HostedTurnOptions<F, {name:string}, unknown>['compact'],
): void {
  if (!options) return;
  const encoder = new TextEncoder();
  const results = messages.filter(message => message.role === 'tool');
  const bytes = results.map(message => encoder.encode(message.result).length);
  let total = bytes.reduce((sum, size) => sum + size, 0);
  for (let i = 0; i < results.length - options.keep && total > options.maxBytes; i++) {
    const next = options.replace(results[i].result);
    const length = encoder.encode(next).length;
    if (length < bytes[i]) {
      results[i].result = next;
      total += length - bytes[i];
    }
  }
}

/** Execute a bounded turn. No durable writes, retries of effects or implicit providers. */
export async function runHostedToolTurn<File, Spec extends {name: string}, Usage>(
  options: HostedTurnOptions<File, Spec, Usage>,
): Promise<HostedTurnResult> {
  const {signal, maxSteps, maxCalls = 128, compact} = options;
  if (!Number.isSafeInteger(maxSteps) || maxSteps < 1 || !Number.isSafeInteger(maxCalls) || maxCalls < 0 ||
      (compact && ![compact.keep, compact.maxBytes].every(n => Number.isSafeInteger(n) && n >= 0))) {
    throw new RangeError('Invalid turn budget');
  }
  let messages: HostedMessage<File>[] = [
    ...(options.history ?? []).map(message => ({...message})), options.request,
  ];
  const calls: HostedTurnResult['calls'] = [];
  for (let step = 0; step < maxSteps; step++) {
    signal?.throwIfAborted();
    compactResults(messages, compact);
    const {system, tools, allowedNames} = options.prepare(step);
    const allowed = new Set(allowedNames ?? tools.map(tool => tool.name));
    const choice = step === 0 ? options.firstChoice : undefined;
    const input = {system, tools, messages: [...messages], ...(signal ? {signal} : {})};
    let streamed = '';
    let accepting = true;
    const forward = options.onText && ((delta: string) => {
      if (!accepting || signal?.aborted) return;
      streamed += delta;
      options.onText!(delta);
    });
    let answer;
    signal?.throwIfAborted();
    try {
      answer = await options.complete(choice ? {...input, toolChoice: choice} : input, forward);
    } catch (error) {
      accepting = false;
      signal?.throwIfAborted();
      if (!choice || streamed || !options.unsupportedChoice?.(error)) throw error;
      signal?.throwIfAborted();
      answer = await options.complete(input);
    } finally {
      accepting = false;
    }
    if (answer.usage !== undefined) options.onUsage?.(answer.usage);
    signal?.throwIfAborted();
    const batch = answer.toolCalls;
    if (!batch.length) return {reason: 'answer', text: answer.text, steps: step + 1, calls};
    // Validate the entire batch before performing the first irreversible operation.
    if (calls.length + batch.length > maxCalls) return {reason: 'limit', text: null, steps: step + 1, calls};
    const ids = new Set<string>();
    for (const call of batch) {
      if (!call.id || !call.name || ids.has(call.id) || !call.args ||
          typeof call.args !== 'object' || Array.isArray(call.args)) throw new TypeError('Invalid tool call');
      ids.add(call.id);
    }
    messages.push({role: 'assistant', text: streamed || null, toolCalls: batch});
    const files: File[] = [];
    for (const call of batch) {
      signal?.throwIfAborted();
      const dispatched = allowed.has(call.name);
      let receipt: HostedReceipt<File>;
      if (!dispatched) {
        receipt = {isError: true, result: JSON.stringify({error:'permission-denied', message:'Tool unavailable for this turn'})};
      } else {
        try {
          receipt = await options.invoke(call, signal);
        } catch (error) {
          signal?.throwIfAborted();
          if (!options.toolFailure) throw error;
          receipt = {isError: true, result: options.toolFailure(error, call)};
        }
      }
      signal?.throwIfAborted();
      calls.push({call, dispatched, ...(receipt.isError ? {error: receipt.result} : {})});
      if (!receipt.isError && receipt.finalReply !== undefined) {
        return {reason: 'receipt', text: receipt.finalReply, steps: step + 1, calls};
      }
      if (receipt.replaceContext) {
        files.length = 0;
        messages = [...receipt.replaceContext, {role: 'assistant', text: null, toolCalls: [call]}];
      }
      messages.push({role: 'tool', toolName: call.name, toolCallId: call.id,
        result: receipt.result, isError: receipt.isError});
      if (!receipt.isError && receipt.attachments) files.push(...receipt.attachments);
      if (receipt.replaceContext) break;
    }
    if (files.length) {
      if (!options.evidence) throw new TypeError('Missing evidence adapter');
      messages.push(options.evidence(files));
    }
  }
  signal?.throwIfAborted();
  return {reason: 'limit', text: null, steps: maxSteps, calls};
}
