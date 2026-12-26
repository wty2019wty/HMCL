// SPDX-FileCopyrightText: Copyright (C) 2026 The HMCL Authors
// SPDX-License-Identifier: GPL-3.0-or-later WITH AdditionRef-HMCL
package org.jackhuang.hmcl.game;

import com.google.gson.JsonObject;
import org.jackhuang.hmcl.util.gson.JsonUtils;
import org.jackhuang.hmcl.util.io.FileUtils;
import org.jetbrains.annotations.NotNullByDefault;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.WRITE;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.jackhuang.hmcl.util.logging.Logger.LOG;

/// Default exclusive [GameRepositoryDraft] implementation.
///
/// Manifest changes are retained in memory until commit. A successful commit writes the final
/// manifests and primary JARs, applies removals and renames, and publishes one new immutable
/// snapshot. Missing new-instance roots are created while committing. Shared library and asset
/// cache writes are outside the rollback boundary. Instances of this class are not thread-safe.
@NotNullByDefault
public final class DefaultGameRepositoryDraft implements GameRepositoryDraft {

    /// Journal file inside a rollback directory recording operations needed to undo an interrupted commit.
    private static final String JOURNAL_FILE_NAME = "operations.jsonl";

    /// Marker file indicating that every filesystem change of the commit completed before publication.
    private static final String COMMITTED_MARKER_FILE_NAME = "committed";

    /// Journal entry type for a created or replaced file.
    private static final String JOURNAL_TYPE_FILE = "file";

    /// Journal entry type for an instance root moved aside for removal.
    private static final String JOURNAL_TYPE_REMOVED = "removed";

    /// File inside the rollback parent directory used to coordinate cleanup across processes.
    private static final String LOCK_FILE_NAME = ".cleanup.lock";

    /// Repository whose published snapshot will be replaced on commit.
    private final DefaultGameRepository repository;

    /// Immutable published snapshot captured when this draft was opened.
    private final DefaultGameRepositorySnapshot baseSnapshot;

    /// Current unpublished manifests keyed by instance id.
    private final Map<GameInstanceID, GameInstanceManifest> manifests = new TreeMap<>();

    /// Instance ids whose final manifests differ from the published snapshot.
    private final Set<GameInstanceID> modifiedIds = new TreeSet<>();

    /// Completed primary JAR sources to copy into instance roots during commit.
    private final Map<GameInstanceID, Path> primaryJarSources = new TreeMap<>();

    /// Instance ids whose root directories were absent before this draft first added them.
    private final Set<GameInstanceID> createdIds = new TreeSet<>();

    /// Instance ids absent from the final manifest set.
    private final Set<GameInstanceID> removedIds = new TreeSet<>();

    /// Ordered instance renames applied to the filesystem during commit.
    private final List<RenameOperation> renames = new ArrayList<>();

    /// Current lifecycle state.
    private GameRepositoryDraft.State state = GameRepositoryDraft.State.OPEN;

    /// Creates an open draft over the repository's current published snapshot.
    ///
    /// @param repository the repository that owns this draft
    DefaultGameRepositoryDraft(DefaultGameRepository repository) {
        this.repository = repository;
        this.baseSnapshot = repository.getSnapshot();
        for (GameInstanceManifest manifest : baseSnapshot.getInstanceManifests()) {
            manifests.put(manifest.id(), manifest);
        }
    }

    /// {@inheritDoc}
    @Override
    public DefaultGameRepository getRepository() {
        return repository;
    }

    @Override
    public DefaultGameRepositorySnapshot getBaseSnapshot() {
        return baseSnapshot;
    }

    /// {@inheritDoc}
    @Override
    public GameRepositoryDraft.State getState() {
        return state;
    }

    /// {@inheritDoc}
    @Override
    public boolean isOpen() {
        return state == GameRepositoryDraft.State.OPEN;
    }

    /// {@inheritDoc}
    @Override
    public boolean isCommitted() {
        return state == GameRepositoryDraft.State.COMMITTED;
    }

    /// {@inheritDoc}
    @Override
    public void put(GameInstanceManifest manifest) throws IOException {
        checkOpen();
        putManifest(manifest, true);
    }

    /// {@inheritDoc}
    @Override
    public void putPrimaryJar(GameInstanceID instanceId, Path source) throws IOException {
        checkOpen();
        if (!manifests.containsKey(instanceId)) {
            throw new NoSuchGameInstanceException(instanceId);
        }

        Path normalizedSource = source.toAbsolutePath().normalize();
        if (!Files.isRegularFile(normalizedSource)) {
            throw new IOException("Primary JAR source is not a regular file: " + normalizedSource);
        }

        Path target = getPrimaryJarTarget(instanceId);
        if (normalizedSource.equals(target)) {
            primaryJarSources.remove(instanceId);
        } else {
            primaryJarSources.put(instanceId, normalizedSource);
        }
    }

    /// {@inheritDoc}
    @Override
    public void remove(GameInstanceID instanceId) {
        checkOpen();
        if (manifests.remove(instanceId) == null) {
            throw new NoSuchGameInstanceException(instanceId);
        }

        modifiedIds.remove(instanceId);
        primaryJarSources.remove(instanceId);
        removedIds.add(instanceId);
    }

    /// {@inheritDoc}
    @Override
    public void rename(GameInstanceID from, GameInstanceID to) throws IOException {
        checkOpen();
        @Nullable GameInstanceManifest source = manifests.get(from);
        if (source == null) {
            throw new NoSuchGameInstanceException(from);
        }
        if (createdIds.contains(from)) {
            throw new IllegalStateException("Cannot rename an instance created by the same draft");
        }
        if (manifests.containsKey(to)) {
            throw new IllegalArgumentException("Target instance already exists: " + to);
        }

        Path targetRoot = baseSnapshot.getLayout().getInstanceRoot(to);
        if (Files.exists(targetRoot)) {
            throw new FileAlreadyExistsException(targetRoot.toString());
        }

        GameInstanceManifest renamedManifest = source;
        if (from.equals(renamedManifest.jar())) {
            renamedManifest = renamedManifest.withJar(null);
        }
        renamedManifest = renamedManifest.withId(to);

        manifests.remove(from);
        modifiedIds.remove(from);
        removedIds.remove(from);
        putManifest(renamedManifest, false);

        @Nullable Path primaryJarSource = primaryJarSources.remove(from);
        if (primaryJarSource != null) {
            primaryJarSources.put(to, primaryJarSource);
        }

        manifests.replaceAll((id, manifest) -> {
            if (!from.equals(manifest.inheritsFrom())) {
                return manifest;
            }
            modifiedIds.add(id);
            return manifest.withInheritsFrom(to);
        });
        renames.add(new RenameOperation(from, to));
    }

    /// Updates one manifest in the in-memory write set.
    ///
    /// @param manifest     the manifest to retain
    /// @param claimNewRoot whether a previously absent instance root should become draft-owned
    /// @throws IOException if a new instance root cannot be reserved
    private void putManifest(
            GameInstanceManifest manifest,
            boolean claimNewRoot) throws IOException {

        GameInstanceID id = manifest.id();
        if (claimNewRoot
                && !manifests.containsKey(id)
                && baseSnapshot.get(id) == null
                && !createdIds.contains(id)) {
            Path root = baseSnapshot.getLayout().getInstanceRoot(id)
                    .toAbsolutePath()
                    .normalize();
            if (!Files.notExists(root)) {
                throw new FileAlreadyExistsException(root.toString(), null,
                        "An unregistered instance directory already exists");
            }
            createdIds.add(id);
        }

        manifests.put(id, manifest);
        removedIds.remove(id);
        modifiedIds.add(id);
    }

    /// {@inheritDoc}
    @Override
    public DefaultGameRepositorySnapshot commit() throws IOException {
        checkOpen();
        repository.checkActiveDraft(this);
        state = GameRepositoryDraft.State.COMMITTING;

        List<RenameOperation> appliedRenames = new ArrayList<>();
        List<RemovedRoot> removedRoots = new ArrayList<>();
        List<AppliedFile> appliedFiles = new ArrayList<>();
        @Nullable Path rollbackDirectory = null;
        DefaultGameRepositorySnapshot committedSnapshot;
        try {
            committedSnapshot = buildCommittedSnapshot();
            if (!renames.isEmpty() || !removedIds.isEmpty()) {
                repository.flushPendingInstanceWrites();
            }
            for (RenameOperation rename : renames) {
                applyRename(rename, appliedRenames);
            }
            materializeCreatedInstanceRoots();

            if (!removedIds.isEmpty() || !modifiedIds.isEmpty() || !primaryJarSources.isEmpty()) {
                Path currentRollbackDirectory = createRollbackDirectory();
                rollbackDirectory = currentRollbackDirectory;
                for (GameInstanceID id : removedIds) {
                    removeInstanceRoot(id, currentRollbackDirectory, removedRoots);
                }
                for (Map.Entry<GameInstanceID, Path> entry : primaryJarSources.entrySet()) {
                    applyPrimaryJar(
                            entry.getKey(),
                            entry.getValue(),
                            currentRollbackDirectory,
                            appliedFiles);
                }
                for (GameInstanceID id : modifiedIds) {
                    @Nullable GameInstanceManifest manifest = manifests.get(id);
                    if (manifest == null) {
                        throw new IllegalStateException("Modified manifest is missing: " + id);
                    }
                    applyManifest(id, manifest, currentRollbackDirectory, appliedFiles);
                }
                // Mark the filesystem changes complete before publication so a later cleanup can
                // distinguish a completed commit from an interrupted one that must be rolled back.
                markRollbackCommitted(currentRollbackDirectory);
            }

            repository.publishDraftSnapshot(this, committedSnapshot);
            state = GameRepositoryDraft.State.COMMITTED;
        } catch (IOException | RuntimeException e) {
            // rollback applied files
            List<AppliedFile> reversedAppliedFiles = new ArrayList<>(appliedFiles);
            Collections.reverse(reversedAppliedFiles);
            for (AppliedFile file : reversedAppliedFiles) {
                try {
                    Files.deleteIfExists(file.targetFile());
                    if (file.backupFile() != null) {
                        moveReplacing(file.backupFile(), file.targetFile());
                    }
                } catch (IOException e1) {
                    e.addSuppressed(e1);
                }
            }

            // rollback removed roots
            List<RemovedRoot> reversedRemovedRoots = new ArrayList<>(removedRoots);
            Collections.reverse(reversedRemovedRoots);
            for (RemovedRoot root : reversedRemovedRoots) {
                try {
                    moveReplacing(root.rollbackRoot(), root.originalRoot());
                } catch (IOException e1) {
                    e.addSuppressed(e1);
                }
            }

            // rollback renames
            List<RenameOperation> reversed = new ArrayList<>(appliedRenames);
            Collections.reverse(reversed);
            for (RenameOperation rename : reversed) {
                DefaultGameRepository.moveInstanceBackups(
                        baseSnapshot.getLayout().getBaseDirectory(),
                        rename.to(),
                        rename.from());
                try {
                    DefaultGameRepository.moveInstanceFiles(
                            baseSnapshot.getLayout().getBaseDirectory(),
                            rename.to(),
                            rename.from());
                } catch (IOException e1) {
                    e.addSuppressed(e1);
                }
            }

            state = GameRepositoryDraft.State.FAILED;
            repository.releaseDraft(this);

            try {
                cleanupCreatedInstanceRoots();
            } catch (Exception e1) {
                e.addSuppressed(e1);
            }

            // cleanup rollback directory
            if (rollbackDirectory != null) {
                try {
                    FileUtils.deleteDirectory(rollbackDirectory);
                } catch (IOException e1) {
                    e.addSuppressed(e1);
                }
            }
            throw e;
        }

        // The removed roots are moved back into the repository directory on their way to the trash,
        // so keep the draft active until they are gone
        try {
            moveRemovedRootsToTrash(removedRoots);
        } finally {
            repository.releaseDraft(this);
        }
        cleanupRollbackDirectoryAfterCommit(rollbackDirectory);
        return committedSnapshot;
    }

    /// Builds the immutable successor snapshot represented by the final manifest write set.
    ///
    /// @return the sealed snapshot to publish after filesystem changes succeed
    private DefaultGameRepositorySnapshot buildCommittedSnapshot() {
        DefaultGameRepositorySnapshot committedSnapshot = baseSnapshot.mutableCopy();
        for (RenameOperation rename : renames) {
            committedSnapshot.remove(rename.from());
        }
        for (GameInstanceID id : removedIds) {
            committedSnapshot.remove(id);
        }
        for (GameInstanceID id : modifiedIds) {
            @Nullable GameInstanceManifest manifest = manifests.get(id);
            if (manifest == null) {
                throw new IllegalStateException("Modified manifest is missing: " + id);
            }
            @Nullable DefaultGameInstance existing = committedSnapshot.get(manifest.id());
            DefaultGameInstance updated = existing != null
                    ? existing.withManifest(committedSnapshot, manifest)
                    : repository.createInstance(committedSnapshot, manifest.id(), manifest);
            committedSnapshot.put(updated);
        }
        committedSnapshot.removeInvalidInstances();
        committedSnapshot.seal();
        return committedSnapshot;
    }

    /// Creates roots reserved for instances added by this draft.
    ///
    /// @throws IOException if a root cannot be created
    private void materializeCreatedInstanceRoots() throws IOException {
        for (GameInstanceID id : createdIds) {
            if (!manifests.containsKey(id)) {
                continue;
            }
            Path root = baseSnapshot.getLayout().getInstanceRoot(id)
                    .toAbsolutePath()
                    .normalize();
            Files.createDirectories(root);
        }
    }

    /// {@inheritDoc}
    @Override
    public void abort() throws IOException {
        if (state == GameRepositoryDraft.State.ABORTED) {
            return;
        }
        if (state == GameRepositoryDraft.State.COMMITTED) {
            throw new IllegalStateException("Draft is already committed");
        }
        if (state == GameRepositoryDraft.State.COMMITTING) {
            throw new IllegalStateException("Draft is committing");
        }
        if (state == GameRepositoryDraft.State.FAILED) {
            return;
        }

        try {
            cleanupCreatedInstanceRoots();
            state = GameRepositoryDraft.State.ABORTED;
        } catch (Exception e) {
            state = GameRepositoryDraft.State.FAILED;
            throw e;
        } finally {
            repository.releaseDraft(this);
        }
    }

    /// {@inheritDoc}
    @Override
    public void close() throws IOException {
        if (state == GameRepositoryDraft.State.OPEN) {
            abort();
        }
    }

    /// Returns the permanent manifest target for an instance.
    ///
    /// Existing instances retain a non-conventional manifest path discovered by refresh. New
    /// instances use the conventional path from the base layout.
    ///
    /// @param id the instance id
    /// @return the permanent manifest path
    private Path getManifestTarget(GameInstanceID id) {
        @Nullable DefaultGameInstance existing = baseSnapshot.get(id);
        return (existing != null ? existing.getManifestFile() : baseSnapshot.getLayout().getInstanceJson(id))
                .toAbsolutePath()
                .normalize();
    }

    /// Returns and validates the permanent target for an instance's own primary JAR.
    ///
    /// Existing instances retain a non-conventional JAR path discovered during refresh. New and
    /// renamed instances use the conventional path from the repository layout.
    ///
    /// @param id the instance id
    /// @return the normalized primary JAR target
    /// @throws IOException if the target escapes the instance root
    private Path getPrimaryJarTarget(GameInstanceID id) throws IOException {
        @Nullable DefaultGameInstance existing = baseSnapshot.get(id);
        Path target = (existing != null
                ? existing.getOwnJarFile()
                : baseSnapshot.getLayout().getInstanceJarFile(id))
                .toAbsolutePath()
                .normalize();
        validateInstanceFileTarget(id, target, "Primary JAR");
        return target;
    }

    /// Verifies that a file target is a strict descendant of its instance root.
    ///
    /// @param id          the owning instance id
    /// @param target      the normalized target path
    /// @param description description used in an exception message
    /// @throws IOException if the target is outside the instance root
    private void validateInstanceFileTarget(
            GameInstanceID id,
            Path target,
            String description) throws IOException {
        Path expectedRoot = baseSnapshot.getLayout().getInstanceRoot(id)
                .toAbsolutePath()
                .normalize();
        if (target.equals(expectedRoot) || !target.startsWith(expectedRoot)) {
            throw new IOException(description + " path escapes instance root: " + target);
        }
    }

    /// Creates a directory for rollback data produced by the current commit attempt.
    ///
    /// @return the new rollback directory
    /// @throws IOException if the directory cannot be created
    private Path createRollbackDirectory() throws IOException {
        Path parent = getRollbackParent(baseSnapshot.getLayout().getBaseDirectory());
        Files.createDirectories(parent);
        return Files.createTempDirectory(parent, "commit-");
    }

    /// Returns the parent directory that holds commit rollback directories.
    static Path getRollbackParent(Path baseDirectory) {
        return baseDirectory.toAbsolutePath()
                .normalize()
                .resolve(".hmcl")
                .resolve("repository-drafts");
    }

    /// Cleans rollback directories left in the repository.
    ///
    /// Completed commits and empty rollback directories are deleted. Uncommitted commits recorded
    /// with a journal are rolled back first so interrupted removals or file replacements do not
    /// lose data. Non-empty directories without a journal are preserved and logged because their
    /// original targets cannot be determined safely.
    ///
    /// Must only be called while no draft is active in this process. The whole scan-and-clean
    /// sequence additionally runs under a process-level file lock inside the rollback parent
    /// directory, so concurrent cleanup by another process or repository instance sharing the
    /// same base directory is serialized and a directory whose commit is still in flight in
    /// another process is left alone. Failures are logged and never thrown.
    ///
    /// @param baseDirectory the repository base directory
    static void cleanupStaleRollbackDirectories(Path baseDirectory) {
        Path parent = getRollbackParent(baseDirectory);
        if (!Files.isDirectory(parent)) {
            return;
        }

        // Serialize the scan-clean-delete sequence against other processes sharing this base
        // directory: without it, two cleaners could both observe an in-flight commit directory
        // (or the still-empty parent) and one could delete the other's rollback data or the
        // parent directory while the other is still working.
        Path lockFile = parent.resolve(LOCK_FILE_NAME);
        try (FileChannel channel = FileChannel.open(lockFile, CREATE, WRITE);
             FileLock lock = acquireCleanupLock(channel)) {
            if (lock == null) {
                LOG.warning("Skipping rollback cleanup because another process is cleaning " + parent);
                return;
            }

            try (var stream = Files.list(parent)) {
                stream.filter(path -> Files.isDirectory(path)
                                && path.getFileName().toString().startsWith("commit-"))
                        .toList()
                        .forEach(DefaultGameRepositoryDraft::cleanupRollbackDirectory);
            } catch (IOException e) {
                LOG.warning("Failed to clean stale rollback directories in " + parent, e);
            }

            try {
                Files.delete(parent);
            } catch (IOException ignored) {
                // Parent is kept when it is not empty (for example it still holds the lock file).
            }
        } catch (IOException e) {
            LOG.warning("Failed to clean stale rollback directories in " + parent, e);
        }
    }

    /// Tries to acquire the cleanup lock without blocking.
    ///
    /// @param channel the channel of the lock file
    /// @return the acquired lock, or `null` when another process holds it or it cannot be acquired
    private static @Nullable FileLock acquireCleanupLock(FileChannel channel) {
        try {
            return channel.tryLock();
        } catch (OverlappingFileLockException | IOException e) {
            // Another process (OverlappingFileLockException) or an unsupported file system
            // (IOException) holds the lock; leave the rollback directories untouched.
            return null;
        }
    }

    /// Cleans one rollback directory by deleting committed data or rolling back interrupted changes.
    ///
    /// @param rollbackDirectory the rollback directory to clean
    private static void cleanupRollbackDirectory(Path rollbackDirectory) {
        if (Files.exists(rollbackDirectory.resolve(COMMITTED_MARKER_FILE_NAME))) {
            deleteRollbackDirectory(rollbackDirectory);
            return;
        }

        Path journalFile = rollbackDirectory.resolve(JOURNAL_FILE_NAME);
        if (Files.isRegularFile(journalFile)) {
            if (!recoverRollbackDirectory(rollbackDirectory, journalFile)) {
                LOG.warning("Keeping rollback directory because recovery failed: " + rollbackDirectory);
                return;
            }
            deleteRollbackDirectory(rollbackDirectory);
            return;
        }

        if (isEmptyDirectoryTree(rollbackDirectory)) {
            deleteRollbackDirectory(rollbackDirectory);
            return;
        }
        LOG.warning("Keeping unrecognized non-empty rollback directory without journal: " + rollbackDirectory);
    }

    /// Deletes a rollback directory and logs failures without throwing.
    ///
    /// @param rollbackDirectory the directory to delete
    private static void deleteRollbackDirectory(Path rollbackDirectory) {
        try {
            FileUtils.deleteDirectory(rollbackDirectory);
        } catch (IOException e) {
            LOG.warning("Failed to remove rollback directory " + rollbackDirectory, e);
        }
    }

    /// Returns whether the directory tree contains no regular files or symbolic links.
    ///
    /// @param directory the directory tree to inspect
    /// @return whether only directories are present
    private static boolean isEmptyDirectoryTree(Path directory) {
        try (var stream = Files.walk(directory)) {
            return stream.allMatch(Files::isDirectory);
        } catch (IOException e) {
            return false;
        }
    }

    /// Rolls back operations recorded in a rollback journal.
    ///
    /// @param rollbackDirectory the rollback directory being recovered
    /// @param journalFile       the journal file listing interrupted operations
    /// @return whether every recorded operation was recovered or already rolled back
    private static boolean recoverRollbackDirectory(Path rollbackDirectory, Path journalFile) {
        List<RollbackEntry> entries = new ArrayList<>();
        try {
            for (String line : Files.readAllLines(journalFile, StandardCharsets.UTF_8)) {
                if (line.isBlank()) {
                    continue;
                }
                JsonObject object = JsonUtils.GSON.fromJson(line, JsonObject.class);
                if (object == null
                        || !object.has("type")
                        || !object.has("target")
                        || !object.has("targetExisted")) {
                    LOG.warning("Malformed rollback journal entry in " + journalFile + ": " + line);
                    return false;
                }
                @Nullable String stored = object.has("stored") && !object.get("stored").isJsonNull()
                        ? object.get("stored").getAsString()
                        : null;
                entries.add(new RollbackEntry(
                        object.get("type").getAsString(),
                        object.get("target").getAsString(),
                        stored,
                        object.get("targetExisted").getAsBoolean()));
            }
        } catch (IOException | RuntimeException e) {
            LOG.warning("Failed to read rollback journal " + journalFile, e);
            return false;
        }

        for (int i = entries.size() - 1; i >= 0; i--) {
            if (!recoverRollbackEntry(rollbackDirectory, entries.get(i))) {
                return false;
            }
        }
        return true;
    }

    /// Recovers one journaled operation.
    ///
    /// @param rollbackDirectory the rollback directory being recovered
    /// @param entry             the journal entry to recover
    /// @return whether the operation was recovered or had not been applied yet
    private static boolean recoverRollbackEntry(Path rollbackDirectory, RollbackEntry entry) {
        Path target = Path.of(entry.target());
        try {
            return switch (entry.type()) {
                case JOURNAL_TYPE_REMOVED -> {
                    if (entry.stored() == null) {
                        LOG.warning("Rollback entry for removed root is missing stored path in " + rollbackDirectory);
                        yield false;
                    }
                    Path stored = Path.of(entry.stored());
                    if (Files.exists(stored)) {
                        if (Files.exists(target)) {
                            LOG.warning("Cannot restore removed instance root because target exists: " + target);
                            yield false;
                        }
                        createParentDirectories(target);
                        moveReplacing(stored, target);
                    }
                    yield true;
                }
                case JOURNAL_TYPE_FILE -> {
                    if (entry.stored() != null) {
                        Path stored = Path.of(entry.stored());
                        if (Files.exists(stored)) {
                            createParentDirectories(target);
                            moveReplacing(stored, target);
                        }
                        yield true;
                    }
                    if (entry.targetExisted()) {
                        LOG.warning("Rollback entry for existing file is missing stored path in " + rollbackDirectory);
                        yield false;
                    }
                    Files.deleteIfExists(target);
                    yield true;
                }
                default -> {
                    LOG.warning("Unknown rollback journal entry type " + entry.type() + " in " + rollbackDirectory);
                    yield false;
                }
            };
        } catch (IOException | RuntimeException e) {
            LOG.warning("Failed to recover rollback entry for " + target, e);
            return false;
        }
    }

    /// Creates the parent directories of a recovered file target when needed.
    ///
    /// @param target the file or directory target
    /// @throws IOException if the parent directories cannot be created
    private static void createParentDirectories(Path target) throws IOException {
        @Nullable Path parent = target.toAbsolutePath().normalize().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
    }

    /// Appends one operation to the rollback journal before the operation is applied.
    ///
    /// @param rollbackDirectory the rollback directory receiving the journal entry
    /// @param type              the operation type
    /// @param target            the permanent path being changed
    /// @param stored            the rollback copy path, or `null` when no existing file was moved
    /// @param targetExisted     whether the target existed before the operation
    /// @throws IOException if the journal cannot be updated
    private static void appendJournalEntry(
            Path rollbackDirectory,
            String type,
            Path target,
            @Nullable Path stored,
            boolean targetExisted) throws IOException {
        JsonObject entry = new JsonObject();
        entry.addProperty("type", type);
        entry.addProperty("target", target.toAbsolutePath().normalize().toString());
        if (stored != null) {
            entry.addProperty("stored", stored.toAbsolutePath().normalize().toString());
        }
        entry.addProperty("targetExisted", targetExisted);
        Files.writeString(
                rollbackDirectory.resolve(JOURNAL_FILE_NAME),
                JsonUtils.UGLY_GSON.toJson(entry) + "\n",
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND,
                StandardOpenOption.SYNC);
    }

    /// Marks a rollback directory as belonging to a completed commit.
    ///
    /// @param rollbackDirectory the rollback directory to mark
    /// @throws IOException if the marker cannot be written
    private static void markRollbackCommitted(Path rollbackDirectory) throws IOException {
        Files.writeString(
                rollbackDirectory.resolve(COMMITTED_MARKER_FILE_NAME),
                "",
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.SYNC);
    }

    /// Applies one instance directory rename.
    ///
    /// @param rename  the requested rename
    /// @param applied rollback records for completed renames
    /// @throws IOException if the source files cannot be renamed
    private void applyRename(RenameOperation rename, List<RenameOperation> applied) throws IOException {
        Path sourceRoot = baseSnapshot.getLayout().getInstanceRoot(rename.from());
        Path targetRoot = baseSnapshot.getLayout().getInstanceRoot(rename.to());
        if (!Files.isDirectory(sourceRoot)) {
            throw new IOException("Instance directory does not exist: " + sourceRoot);
        }
        if (Files.exists(targetRoot)) {
            throw new FileAlreadyExistsException(targetRoot.toString());
        }

        DefaultGameRepository.moveInstanceFiles(
                baseSnapshot.getLayout().getBaseDirectory(),
                rename.from(),
                rename.to());
        DefaultGameRepository.moveInstanceBackups(
                baseSnapshot.getLayout().getBaseDirectory(),
                rename.from(),
                rename.to());
        applied.add(rename);
    }

    /// Moves one removed instance root into the commit rollback directory.
    ///
    /// @param id                the removed instance id
    /// @param rollbackDirectory the directory owned by the current commit attempt
    /// @param removed           rollback records for roots moved out of the repository
    /// @throws IOException if the root cannot be moved into the rollback directory
    private void removeInstanceRoot(
            GameInstanceID id,
            Path rollbackDirectory,
            List<RemovedRoot> removed) throws IOException {
        Path root = baseSnapshot.getLayout().getInstanceRoot(id);
        if (Files.notExists(root)) {
            return;
        }

        Path removals = rollbackDirectory.resolve("removed");
        Files.createDirectories(removals);
        Path rollbackRoot = Files.createTempDirectory(removals, "instance-");
        Files.delete(rollbackRoot);
        appendJournalEntry(rollbackDirectory, JOURNAL_TYPE_REMOVED, root, rollbackRoot, false);
        moveReplacing(root, rollbackRoot);
        removed.add(new RemovedRoot(root, rollbackRoot));
    }

    /// Writes one manifest while retaining a rollback copy.
    ///
    /// @param id                the instance whose manifest will be replaced
    /// @param manifest          the final manifest
    /// @param rollbackDirectory the directory owned by the current commit attempt
    /// @param applied           rollback records for changes already started
    /// @throws IOException if the target cannot be backed up or replaced
    private void applyManifest(
            GameInstanceID id,
            GameInstanceManifest manifest,
            Path rollbackDirectory,
            List<AppliedFile> applied) throws IOException {
        String json = JsonUtils.GSON.toJson(manifest);
        Path target = getManifestTarget(id);
        validateInstanceFileTarget(id, target, "Manifest");

        Files.createDirectories(target.getParent());
        @Nullable Path backup = prepareBackup(target, rollbackDirectory, "manifest-", ".json");
        applied.add(new AppliedFile(target, backup));
        Files.writeString(target, json);
    }

    /// Copies a completed primary JAR into its permanent instance location while retaining a
    /// rollback copy of an existing target.
    ///
    /// @param id                the instance receiving the JAR
    /// @param source            the completed source JAR
    /// @param rollbackDirectory the directory holding rollback files
    /// @param applied           rollback records for files already changed
    /// @throws IOException if the source or target cannot be read or written
    private void applyPrimaryJar(
            GameInstanceID id,
            Path source,
            Path rollbackDirectory,
            List<AppliedFile> applied) throws IOException {
        if (!Files.isRegularFile(source)) {
            throw new IOException("Primary JAR source is not a regular file: " + source);
        }

        Path target = getPrimaryJarTarget(id);
        Files.createDirectories(target.getParent());
        @Nullable Path backup = prepareBackup(target, rollbackDirectory, "jar-", ".jar");
        applied.add(new AppliedFile(target, backup));
        Files.copy(source, target, StandardCopyOption.REPLACE_EXISTING);
    }

    /// Journals and prepares the rollback copy of an existing target.
    ///
    /// The journal entry is written before the target is moved so an interrupted commit can be
    /// rolled back by [#cleanupStaleRollbackDirectories(Path)].
    ///
    /// @param target            the file about to be replaced
    /// @param rollbackDirectory the directory holding rollback files
    /// @param prefix            the backup file prefix
    /// @param suffix            the backup file suffix
    /// @return the backup path, or `null` when the target did not exist
    /// @throws IOException if the journal cannot be updated or the target cannot be moved aside
    private static @Nullable Path prepareBackup(
            Path target,
            Path rollbackDirectory,
            String prefix,
            String suffix) throws IOException {
        boolean targetExisted = !Files.notExists(target);
        @Nullable Path backup = null;
        if (targetExisted) {
            Path backups = rollbackDirectory.resolve("backups");
            Files.createDirectories(backups);
            backup = Files.createTempFile(backups, prefix, suffix);
            Files.delete(backup);
        }
        appendJournalEntry(rollbackDirectory, JOURNAL_TYPE_FILE, target, backup, targetExisted);
        if (backup != null) {
            moveReplacing(target, backup);
        }
        return backup;
    }

    /// Removes instance roots first created by this draft.
    private void cleanupCreatedInstanceRoots() throws IOException {
        ArrayList<IOException> exceptions = null;
        for (GameInstanceID id : createdIds) {
            try {
                Path root = baseSnapshot.getLayout().getInstanceRoot(id);
                if (Files.exists(root)) {
                    FileUtils.deleteDirectory(root);
                }
            } catch (IOException | RuntimeException e) {
                if (exceptions == null)
                    exceptions = new ArrayList<>(1);

                IOException cleanupException = e instanceof IOException ioException
                        ? ioException
                        : new IOException("Failed to remove draft-created instance " + id, e);

                exceptions.add(cleanupException);
            }
        }

        if (exceptions != null) {
            if (exceptions.size() == 1) {
                throw exceptions.get(0);
            } else {
                IOException aggregate = new IOException("Failed to remove one or more draft-created instances");
                for (IOException e : exceptions) {
                    aggregate.addSuppressed(e);
                }
                throw aggregate;
            }
        }
    }

    /// Moves the roots of removed instances to the trash after a successful commit.
    ///
    /// Failures are logged and never thrown, because the commit has already succeeded.
    ///
    /// @param removedRoots the roots removed by the commit
    private void moveRemovedRootsToTrash(List<RemovedRoot> removedRoots) {
        for (RemovedRoot root : removedRoots) {
            try {
                moveRemovedRootToTrash(root);
            } catch (IOException | RuntimeException e) {
                LOG.warning("Failed to move removed instance directory " + root.rollbackRoot() + " to the trash", e);
            }
        }
    }

    /// Moves one removed root to the trash.
    ///
    /// The root is first moved next to its original location as `<name>_removed`, the name shown
    /// by the removal dialog, so that restoring it from the trash puts it back there. If that name
    /// is taken, a numeric suffix is added. If the root cannot be trashed, it is moved back into the
    /// rollback directory and deleted with it.
    ///
    /// @param root the removed root
    /// @throws IOException if the root cannot be moved next to its original location
    private void moveRemovedRootToTrash(RemovedRoot root) throws IOException {
        Path originalRoot = root.originalRoot().toAbsolutePath().normalize();
        String name = FileUtils.getName(originalRoot) + "_removed";
        Path trashCandidate = originalRoot.resolveSibling(name);
        for (int i = 1; Files.exists(trashCandidate, LinkOption.NOFOLLOW_LINKS); i++) {
            trashCandidate = originalRoot.resolveSibling(name + "_" + i);
        }
        Files.move(root.rollbackRoot(), trashCandidate);

        try {
            if (repository.moveToTrash(trashCandidate)) {
                return;
            }
        } catch (RuntimeException e) {
            LOG.warning("Failed to move " + trashCandidate + " to the trash", e);
        }

        try {
            Files.move(trashCandidate, root.rollbackRoot());
        } catch (IOException e) {
            LOG.warning("Failed to move " + trashCandidate + " back to " + root.rollbackRoot(), e);
            DefaultGameRepository.deleteRemovedInstanceDirectory(trashCandidate);
        }
    }

    /// Removes rollback data after a successful commit without changing its outcome.
    ///
    /// @param rollbackDirectory the directory to remove, or `null` if none was created
    private static void cleanupRollbackDirectoryAfterCommit(@Nullable Path rollbackDirectory) {
        if (rollbackDirectory == null) {
            return;
        }
        try {
            FileUtils.deleteDirectory(rollbackDirectory);
        } catch (IOException e) {
            LOG.warning("Failed to remove commit rollback directory " + rollbackDirectory, e);
        }
    }

    /// Moves a file to `target`, using an atomic move when supported by the file system.
    ///
    /// @param source the source file
    /// @param target the target file
    /// @throws IOException if both atomic and regular replacement fail
    private static void moveReplacing(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException atomicFailure) {
            try {
                Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException replacementFailure) {
                replacementFailure.addSuppressed(atomicFailure);
                throw replacementFailure;
            }
        }
    }

    /// Ensures the draft accepts changes.
    ///
    /// @throws IllegalStateException if the draft is not open
    private void checkOpen() {
        if (state != GameRepositoryDraft.State.OPEN) {
            throw new IllegalStateException("Draft is " + state.name().toLowerCase(Locale.ROOT));
        }
    }

    /// Records enough information to roll back one file replacement.
    ///
    /// @param targetFile the permanent file path
    /// @param backupFile the prior file backup, or `null` when no prior file existed
    private record AppliedFile(
            Path targetFile,
            @Nullable Path backupFile) {
    }

    /// One operation recorded in a rollback journal.
    ///
    /// @param type          the operation type
    /// @param target        the permanent path changed by the operation
    /// @param stored        the rollback copy path, or `null` when no existing file was moved
    /// @param targetExisted whether the target existed before the operation
    private record RollbackEntry(
            String type,
            String target,
            @Nullable String stored,
            boolean targetExisted) {
    }

    /// Records an instance rename requested by the draft.
    ///
    /// @param from the source instance id
    /// @param to   the target instance id
    private record RenameOperation(GameInstanceID from, GameInstanceID to) {
    }

    /// Records an instance root moved aside for rollback during commit.
    ///
    /// @param originalRoot the published instance root
    /// @param rollbackRoot the temporary rollback path
    private record RemovedRoot(Path originalRoot, Path rollbackRoot) {
    }
}
