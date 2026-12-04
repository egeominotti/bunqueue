export class LineBuffer {
  private buffer = '';
  private readonly maxBufferSize: number;

  constructor(maxBufferSize = 1024 * 1024) {
    this.maxBufferSize = maxBufferSize;
  }

  addData(data: string): string[] {
    if (this.buffer.length + data.length > this.maxBufferSize) {
      this.buffer = '';
      throw new Error(`Line buffer exceeds maximum size of ${this.maxBufferSize} bytes`);
    }
    this.buffer += data;
    const lines: string[] = [];
    let start = 0;
    let newlineIndex: number;
    while ((newlineIndex = this.buffer.indexOf('\n', start)) !== -1) {
      const line = this.buffer.slice(start, newlineIndex).trim();
      if (line.length > 0) lines.push(line);
      start = newlineIndex + 1;
    }
    if (start > 0) {
      this.buffer = this.buffer.slice(start);
    }
    return lines;
  }

  getRemaining(): string {
    return this.buffer;
  }

  clear(): void {
    this.buffer = '';
  }
}
