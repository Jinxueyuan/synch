import { purgeEntryHistory } from "../blobs/lifecycle";
import { enqueueCommitMaintenance } from "../maintenance/jobs";
import { SyncCoordinatorApplicationError } from "../errors";
import type { CoordinatorUnitOfWork } from "../ports/unit-of-work";
import { decideEntryHistoryClear } from "../../domain/replication/entry-policy";
import type { ClearInput } from "../../domain/replication/types";

type ClearUnitOfWork = CoordinatorUnitOfWork<"entries" | "versions" | "blobReferences" | "state" | "maintenance">;

/**
 * Clear every retained version of a live entry and let blob GC release the
 * freed names. The current revision keeps its own blob reference.
 */
export async function clearEntryVersions(
	unitOfWork: ClearUnitOfWork,
	wake: (vaultId: string) => Promise<void>,
	vaultId: string,
	input: ClearInput,
	now: number,
) {
	const outcome = unitOfWork.run(stores => {
		const session = stores.state.readSessionState();
		if (session?.vaultId !== vaultId) throw new SyncCoordinatorApplicationError("vault_mismatch");
		if (session.syncPausedAt !== null) throw new SyncCoordinatorApplicationError("sync_paused");

		const decision = decideEntryHistoryClear({
			current: stores.entries.readEntry(input.entryId),
		});
		if (decision.kind === "not_found") {
			throw new SyncCoordinatorApplicationError("not_found", {
				message: "entry not found",
			});
		}
		if (decision.kind === "deleted_entry") {
			throw new SyncCoordinatorApplicationError("entry_deleted", {
				message: "deleted entries keep their history until purged",
			});
		}

		const clearedCount = stores.versions.countEntryVersions(input.entryId, now);
		purgeEntryHistory(stores, input.entryId, now);
		if (clearedCount > 0) enqueueCommitMaintenance(stores, now, now);
		return { clearedCount };
	});

	if (outcome.clearedCount > 0) await wake(vaultId);
	return { clearedCount: outcome.clearedCount };
}
