export interface Policy {
  disabled?: readonly string[];
  allowMiniApps?: boolean;
}
export interface Options extends Policy {
  onAsk?: (message: string) => void;
  images?: Record<string, string>;
  theme?: {
    background?: string;
    color?: string;
    muted?: string;
    accent?: string;
    border?: string;
  };
  mapStyle?: string | false;
}
/** Never a route, capability or grant. Resolve against the current reader's scope. */
export type EntityReference = {
  readonly kind: string;
  readonly id: string;
  readonly params?: Readonly<Record<string, string>>;
};
export type Block = {
  items?: { title: string; entity?: EntityReference; [key: string]: unknown }[];
  version: 1;
  type: string;
  title: string;
  fallback: string;
  [key: string]: unknown;
};
export type ResponsePart =
  | { kind: "text"; text: string }
  | { kind: "ui_block"; block: Block };
export declare function responseInstructions(options?: Policy): string;
export declare function validateBlock(
  value: unknown,
  options?: Policy,
): Block | null;
export declare function parseResponse(
  text: string,
  options?: Policy,
): { text: string; parts: ResponsePart[] };
export declare function responseParts(
  parts: unknown,
  options?: Policy,
): ResponsePart[];

export declare function orderedResponseParts(
  parts: unknown,
  allowedIds: readonly string[],
  options?: Policy,
): (ResponsePart | { kind: "attachment"; id: string })[];
