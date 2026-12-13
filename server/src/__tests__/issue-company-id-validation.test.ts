import { describe, expect, it } from "vitest";
import type { Db } from "@paperclipai/db";
import { HttpError } from "../errors.js";
import { issueService } from "../services/issues.js";

function expectBadCompanyId(promise: Promise<unknown>) {
  return promise.then(
    () => {
      throw new Error("expected malformed companyId to be rejected");
    },
    (error: unknown) => {
      expect(error).toBeInstanceOf(HttpError);
      expect((error as HttpError).status).toBe(400);
      expect((error as HttpError).message).toBe("companyId must be a valid UUID");
    },
  );
}

describe("issue companyId validation", () => {
  const service = issueService({} as Db);

  it("rejects a malformed companyId before the issue-list query reaches Postgres", async () => {
    await expectBadCompanyId(service.list("0", { status: "todo,in_progress,in_review,blocked,done" }));
  });

  it("applies the same guard to the count path", async () => {
    await expectBadCompanyId(service.count("0", { attention: "blocked" }));
  });
});
