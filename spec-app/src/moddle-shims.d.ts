// Ambient module declarations for the moddle parsers, which ship no types.
// We only use a thin slice of each: the constructor + async fromXML(). The
// parsed tree is walked as generic nodes (see symbol-index.ts).

declare module "bpmn-moddle" {
  export interface ParseResult {
    rootElement: any;
    references?: unknown[];
    warnings?: unknown[];
    elementsById?: Record<string, unknown>;
  }
  // bpmn-moddle >= 10 has a named export only (`export { SimpleBpmnModdle as BpmnModdle }`).
  export class BpmnModdle {
    constructor(packages?: Record<string, unknown>);
    fromXML(xml: string, typeName?: string): Promise<ParseResult>;
  }
}

declare module "dmn-moddle" {
  export interface ParseResult {
    rootElement: any;
  }
  // dmn-moddle >= 12 has a named export only (`export { simple as DmnModdle }`).
  export class DmnModdle {
    constructor(packages?: Record<string, unknown>);
    fromXML(xml: string, typeName?: string): Promise<ParseResult>;
  }
}

declare module "zeebe-bpmn-moddle/resources/zeebe.json" {
  const descriptor: Record<string, unknown>;
  export default descriptor;
}
