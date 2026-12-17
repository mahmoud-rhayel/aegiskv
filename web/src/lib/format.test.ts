import { describe, expect, it } from "vitest";
import { fmtMs, fmtRate, niceMax } from "./format";

describe("format", () => {
  it("rounds axis maxima to nice numbers", () => {
    expect(niceMax(0)).toBe(1);
    expect(niceMax(7)).toBe(10);
    expect(niceMax(180)).toBe(200);
    expect(niceMax(2100)).toBe(2500);
    expect(niceMax(4999)).toBe(5000);
  });
  it("formats rates and latencies", () => {
    expect(fmtRate(1234)).toBe("1.23k");
    expect(fmtRate(42)).toBe("42");
    expect(fmtMs(0)).toBe("–");
    expect(fmtMs(1.5)).toBe("1.50 ms");
    expect(fmtMs(250)).toBe("250 ms");
  });
});
