export interface SocketWrapper {
  write: (data: Uint8Array | string) => void;
  end: () => void;
  frameParser: FrameParser;
}

export interface FrameParser {
  addData(data: Uint8Array): Uint8Array[];
  forEachFrame?(data: Uint8Array, onFrame: (frame: Uint8Array) => void | boolean): void;
}
