import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, test } from "vitest";
import { checkWorkerTextUpload, workerDocumentText } from "./worker-text-input.js";

const homes: string[] = [];
afterEach(async () => {
  await Promise.all(homes.splice(0).map((home) => rm(home, { recursive: true, force: true })));
});
async function fixture(data: Buffer, fileName = "model.ts") {
  const home = await mkdtemp(join(tmpdir(), "worker-document-"));
  homes.push(home);
  const id = `upload_${randomUUID()}`;
  await mkdir(join(home, "uploads", id), { recursive: true });
  const path = join(home, "uploads", id, fileName);
  await writeFile(path, data);
  return {
    home,
    file: {
      type: "uploaded_file" as const,
      id,
      fileName,
      path,
      size: data.length,
      mimeType: "application/octet-stream",
    },
  };
}
test("resolves exact source bytes from this Host, never from the client path", async () => {
  const source = "\uFEFF  @other.md\n/compact\r\n  ";
  const a = await fixture(Buffer.from(source));
  const b = await fixture(Buffer.from("other"));
  expect(await workerDocumentText(a.home, "explain", [{ ...a.file, path: b.file.path }])).toContain(
    `model.ts\n${source}\n[End of file]`,
  );
  await expect(workerDocumentText(b.home, "", [a.file])).rejects.toThrow(/unavailable/);
});
test("rejects a partial message rather than stripping unreadable files", async () => {
  for (const bytes of [Buffer.from([0xc3, 0x28]), Buffer.from([65, 0])]) {
    const { home, file } = await fixture(bytes);
    await expect(workerDocumentText(home, "keep this", [file])).rejects.toThrow();
  }
  const { home, file } = await fixture(Buffer.alloc(33 * 1024, 65));
  await expect(workerDocumentText(home, "", [file, file])).rejects.toThrow(/64 KiB/);
  expect(() => checkWorkerTextUpload("report.pdf", 3)).toThrow(/Markdown/);
});
