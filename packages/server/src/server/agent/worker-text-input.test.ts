import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, test } from "vitest";
import {
  checkWorkerTextUpload,
  normalizeWorkerUploadFileName,
  workerDocumentText,
} from "./worker-text-input.js";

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

test("normalizes Windows and POSIX upload paths to safe basenames without relaxing checks", () => {
  expect(normalizeWorkerUploadFileName("C:\\Users\\demo\\notes.md")).toBe("notes.md");
  expect(normalizeWorkerUploadFileName("C:notes.md")).toBe("notes.md");
  expect(normalizeWorkerUploadFileName("/tmp/docs/readme.md")).toBe("readme.md");
  expect(normalizeWorkerUploadFileName("..\\nested\\Dockerfile")).toBe("Dockerfile");
  expect(normalizeWorkerUploadFileName("C:\\Users\\演示\\笔记.md")).toBe("笔记.md");
  expect(() =>
    checkWorkerTextUpload(normalizeWorkerUploadFileName("C:\\Users\\demo\\notes.md"), 12),
  ).not.toThrow();
  expect(() =>
    checkWorkerTextUpload(normalizeWorkerUploadFileName("C:notes.md"), 12),
  ).not.toThrow();

  for (const rejected of [
    "C:\\Users\\demo\\",
    "/tmp/dir/",
    "C:\\Users\\demo\\.md",
    "C:\\Users\\demo\\   .md",
    "C:\\Users\\demo\\evil.exe",
    "C:\\Users\\demo\\a:b.md",
    "foo:bar.md",
    "C:\\Users\\bad\n\\notes.md",
  ]) {
    expect(() => checkWorkerTextUpload(normalizeWorkerUploadFileName(rejected), 12)).toThrow(
      /Markdown/,
    );
  }
});
