// SPDX-FileCopyrightText: Copyright (C) 2021 The HMCL Authors
// SPDX-License-Identifier: GPL-3.0-or-later WITH AdditionRef-HMCL
package org.jackhuang.hmcl.ui.instances;

import com.jfoenix.controls.JFXButton;
import javafx.application.Platform;
import javafx.stage.FileChooser;
import org.jackhuang.hmcl.addon.RemoteAddon;
import org.jackhuang.hmcl.auth.Account;
import org.jackhuang.hmcl.auth.authlibinjector.AuthlibInjectorAccount;
import org.jackhuang.hmcl.download.DefaultDependencyManager;
import org.jackhuang.hmcl.download.DownloadCandidates;
import org.jackhuang.hmcl.download.DownloadProvider;
import org.jackhuang.hmcl.download.game.GameAssetDownloadTask;
import org.jackhuang.hmcl.download.game.GameDownloadTask;
import org.jackhuang.hmcl.download.game.GameLibrariesTask;
import org.jackhuang.hmcl.game.*;
import org.jackhuang.hmcl.setting.Accounts;
import org.jackhuang.hmcl.setting.AuthlibInjectorServers;
import org.jackhuang.hmcl.setting.GameDirectoryManager;
import org.jackhuang.hmcl.setting.SettingsManager;
import org.jackhuang.hmcl.task.FileDownloadTask;
import org.jackhuang.hmcl.task.Schedulers;
import org.jackhuang.hmcl.task.Task;
import org.jackhuang.hmcl.ui.Controllers;
import org.jackhuang.hmcl.ui.FXUtils;
import org.jackhuang.hmcl.ui.account.CreateAccountPane;
import org.jackhuang.hmcl.ui.construct.DialogCloseEvent;
import org.jackhuang.hmcl.ui.construct.MessageDialogPane;
import org.jackhuang.hmcl.ui.construct.PromptDialogPane;
import org.jackhuang.hmcl.ui.construct.TaskDialogPane;
import org.jackhuang.hmcl.ui.construct.Validator;
import org.jackhuang.hmcl.ui.download.ModpackInstallWizardProvider;
import org.jackhuang.hmcl.ui.export.ExportWizardProvider;
import org.jackhuang.hmcl.util.StringUtils;
import org.jackhuang.hmcl.util.TaskCancellationAction;
import org.jackhuang.hmcl.util.gson.JsonUtils;
import org.jackhuang.hmcl.util.i18n.I18n;
import org.jackhuang.hmcl.util.io.FileUtils;
import org.jackhuang.hmcl.util.platform.OperatingSystem;
import org.jackhuang.hmcl.util.platform.SystemInfo;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.Unmodifiable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.jackhuang.hmcl.util.i18n.I18n.i18n;
import static org.jackhuang.hmcl.util.logging.Logger.LOG;

public final class Instances {
    private Instances() {
    }

    public static void addNewGame() {
        Controllers.getDownloadPage().showGameDownloads();
        Controllers.navigate(Controllers.getDownloadPage());
    }

    public static void importModpack() {
        HMCLGameRepository repository = GameDirectoryManager.getSelectedRepository();
        if (repository.isLoaded()) {
            Controllers.getDecorator().startWizard(new ModpackInstallWizardProvider(repository), i18n("install.modpack"));
        }
    }

    /// Downloads a modpack and opens its installation wizard for the supplied repository.
    /// Downloads completed in the background retain an installation action in the task list.
    ///
    /// @param downloadProvider the provider used to download the archive
    /// @param repository the installation target, retained if the selected directory changes
    /// @param instanceId the instance to update, or `null` to install a new instance
    /// @param mod the modpack metadata
    /// @param file the archive version to download
    public static void downloadModpackImpl(DownloadProvider downloadProvider, HMCLGameRepository repository, @Nullable GameInstanceID instanceId, RemoteAddon mod, RemoteAddon.Version file) {
        Path modpack;
        DownloadCandidates downloadURLs;
        try {
            downloadURLs = downloadProvider.getDownloadCandidates(file.file().url());
            modpack = Files.createTempFile("modpack", ".zip");
        } catch (IOException | IllegalArgumentException e) {
            Controllers.dialog(
                    i18n("install.failed.downloading.detail", file.file().url()) + "\n" + StringUtils.getStackTrace(e),
                    i18n("download.failed.no_code"), MessageDialogPane.MessageType.ERROR);
            return;
        }
        TaskDialogPane pane = new TaskDialogPane(TaskCancellationAction.NORMAL);
        pane.setTitle(i18n("modpack.download.title", file.file().filename()));
        Task<?> task = new FileDownloadTask(downloadURLs, modpack, file.file().getIntegrityCheck())
                .setName(file.name())
                .whenCompleteAsync(Schedulers.javafx(), (ignored, e) -> {
                    if (e == null) {
                        ModpackInstallWizardProvider installWizardProvider;
                        if (instanceId != null)
                            installWizardProvider = new ModpackInstallWizardProvider(repository, modpack, instanceId);
                        else
                            installWizardProvider = new ModpackInstallWizardProvider(repository, modpack);
                        if (StringUtils.isNotBlank(mod.iconUrl()))
                            installWizardProvider.setIconUrl(mod.iconUrl());
                        if (!pane.runOrDeferCompletionAction(i18n("button.install"), i18n("modpack.install.ready"),
                                () -> Controllers.getDecorator().startWizard(installWizardProvider))) {
                            Controllers.showToast(i18n("modpack.download.completed"));
                        }
                    } else if (!(e instanceof CancellationException)) {
                        Controllers.dialog(
                                i18n("install.failed.downloading.detail", file.file().url()) + "\n" + StringUtils.getStackTrace(e),
                                i18n("download.failed.no_code"), MessageDialogPane.MessageType.ERROR);
                    }
                });
        pane.setTask(task);
        Controllers.dialog(pane);
        pane.startTask();
    }

    public static void deleteInstance(HMCLGameInstance gameInstance) {
        HMCLGameRepository repository = gameInstance.getRepository();
        GameInstanceID instanceId = gameInstance.getId();
        boolean isIndependent = gameInstance.getRunDirectory().toAbsolutePath().normalize()
                .equals(gameInstance.getInstanceRoot().toAbsolutePath().normalize());
        String message = isIndependent ? i18n("instance.manage.remove.confirm.independent", instanceId) :
                i18n("instance.manage.remove.confirm.trash", instanceId, instanceId + "_removed");

        JFXButton deleteButton = new JFXButton(i18n("button.delete"));
        deleteButton.getStyleClass().add("dialog-error");
        deleteButton.setOnAction(e -> {
            Task.supplyAsync(Schedulers.io(), () -> repository.removeInstanceFromDisk(instanceId))
                    .whenCompleteAsync(Schedulers.javafx(), (result, exception) -> {
                        if (exception != null || !Boolean.TRUE.equals(result)) {
                            Controllers.dialog(i18n("instance.manage.remove.failed"), i18n("message.error"), MessageDialogPane.MessageType.ERROR);
                        }
                    }).start();
        });

        Controllers.confirmAction(message, i18n("message.warning"), MessageDialogPane.MessageType.WARNING, deleteButton);
    }

    public static CompletableFuture<String> renameInstance(HMCLGameInstance gameInstance) {
        HMCLGameRepository repository = gameInstance.getRepository();
        GameInstanceID instanceId = gameInstance.getId();
        return Controllers.prompt(i18n("instance.manage.rename.message"), (newName, handler) -> {
            if (newName.equals(instanceId.toString())) {
                handler.resolve();
                return;
            }
            GameInstanceID oldInstanceId = instanceId;
            GameInstanceID newInstanceId = new GameInstanceID(newName);
            if (repository.renameInstance(oldInstanceId, newInstanceId)) {
                handler.resolve();
                repository.refreshAsync()
                        .thenRunAsync(Schedulers.javafx(), () -> {
                            if (repository.hasInstance(newInstanceId)) {
                                repository.setSelectedInstance(repository.getInstance(newInstanceId));
                            }
                        }).start();
            } else {
                handler.reject(i18n("instance.manage.rename.fail"));
            }
        }, instanceId.toString(),
            new Validator(i18n("install.new_game.malformed"), HMCLGameRepository::isValidInstanceId),
            new Validator(i18n("install.new_game.already_exists"), newVersionName -> !repository.instanceIdConflicts(newVersionName) || newVersionName.equals(instanceId.toString())));
    }

    public static void exportInstance(HMCLGameInstance gameInstance) {
        Controllers.getDecorator().startWizard(new ExportWizardProvider(gameInstance), i18n("modpack.wizard"));
    }

    public static void openFolder(HMCLGameInstance gameInstance) {
        FXUtils.openFolder(gameInstance.getRunDirectory());
    }

    public static void installFromJson(HMCLGameRepository repository, Path file) {
        GameInstanceManifest manifest;
        try {
            manifest = JsonUtils.fromJsonFile(file, GameInstanceManifest.class);
            if (manifest == null)
                throw new IllegalArgumentException("Missing game manifest");
            if (manifest.inheritsFrom() != null)
                throw new IllegalArgumentException("Game manifest inherits from another manifest");
        } catch (Exception e) {
            LOG.warning("Failed to read game manifest from " + file, e);
            Controllers.dialog(i18n("install.new_game.malformed_json"), i18n("message.error"), MessageDialogPane.MessageType.ERROR);
            return;
        }

        Controllers.prompt(i18n("instance.manage.duplicate.prompt"), (result, handler) -> {
            handler.resolve();

            GameInstanceID instanceId = new GameInstanceID(result);

            DefaultDependencyManager dependencyManager = repository.getDependency();
            GameInstanceManifest newManifest = manifest.withId(instanceId).withJar(instanceId);
            GameDownloadTask gameDownloadTask = new GameDownloadTask(
                    dependencyManager,
                    newManifest);
            AtomicReference<GameRepositoryDraft> activeDraft = new AtomicReference<>();

            Controllers.taskDialog(
                    Task.supplyAsync(() -> {
                                GameRepositoryDraft draft = repository.openDraft();
                                activeDraft.set(draft);
                                return draft;
                            })
                            .thenComposeAsync(draft -> Task.allOf(
                                    gameDownloadTask,
                                    Task.allOf(
                                            new GameAssetDownloadTask(
                                                    dependencyManager,
                                                    newManifest,
                                                    GameAssetDownloadTask.DOWNLOAD_INDEX_FORCIBLY,
                                                    true),
                                            new GameLibrariesTask(dependencyManager, newManifest, true))
                                            .handle((ignored, failure) -> null)))
                            .thenAcceptAsync(ignored -> {
                                GameRepositoryDraft draft = activeDraft.get();
                                if (draft == null) {
                                    throw new IllegalStateException("Game repository draft is unavailable");
                                }
                                draft.put(newManifest);
                                draft.putPrimaryJar(instanceId, gameDownloadTask.resultNow());
                                draft.commit();
                            })
                            .whenCompleteAsync((ignored, exception) -> {
                                GameRepositoryDraft draft = activeDraft.getAndSet(null);
                                if (draft != null && draft.isOpen()) {
                                    draft.abort();
                                }
                            })
                            .whenCompleteAsync(Schedulers.javafx(), (ignored, exception) -> {
                                if (exception == null) {
                                    repository.setSelectedInstance(repository.getInstance(instanceId));
                                } else {
                                    Controllers.dialog(
                                            I18n.localizeErrorMessage(exception), i18n("install.failed"), MessageDialogPane.MessageType.ERROR);
                                }
                            }), i18n("install.new_game"), TaskCancellationAction.NORMAL);
        }, FileUtils.getNameWithoutExtension(file), new Validator(i18n("install.new_game.malformed"), HMCLGameRepository::isValidInstanceId), new Validator(i18n("install.new_game.already_exists"), newVersionName -> !repository.instanceIdConflicts(newVersionName)));
    }

    public static void duplicateInstance(HMCLGameInstance gameInstance) {
        HMCLGameRepository repository = gameInstance.getRepository();
        GameInstanceID instanceId = gameInstance.getId();
        Controllers.prompt(
                new PromptDialogPane.Builder(i18n("instance.manage.duplicate.prompt"), (res, handler) -> {
                    String newInstanceName = ((PromptDialogPane.Builder.StringQuestion) res.get(1)).getValue();
                    GameInstanceID newInstanceId = new GameInstanceID(newInstanceName);
                    boolean copySaves = ((PromptDialogPane.Builder.BooleanQuestion) res.get(2)).getValue();
                    Task.runAsync(() -> repository.duplicateInstance(instanceId, newInstanceId, copySaves))
                            .thenCompose(repository.refreshAsync())
                            .whenCompleteAsync(Schedulers.javafx(), (result, exception) -> {
                                if (exception == null) {
                                    handler.resolve();
                                } else {
                                    handler.reject(StringUtils.getStackTrace(exception));
                                    if (!repository.instanceIdConflicts(newInstanceId)) {
                                        repository.removeInstanceFromDisk(newInstanceId);
                                    }
                                }
                            }).start();
                })
                        .addQuestion(new PromptDialogPane.Builder.HintQuestion(i18n("instance.manage.duplicate.confirm")))
                        .addQuestion(new PromptDialogPane.Builder.StringQuestion(null, instanceId.toString(),
                                new Validator(i18n("install.new_game.malformed"), HMCLGameRepository::isValidInstanceId),
                                new Validator(i18n("install.new_game.already_exists"), newVersionName -> !repository.instanceIdConflicts(newVersionName))))
                        .addQuestion(new PromptDialogPane.Builder.BooleanQuestion(i18n("instance.manage.duplicate.duplicate_save"), false)));
    }

    public static void updateInstance(HMCLGameInstance gameInstance) {
        Controllers.getDecorator().startWizard(new ModpackInstallWizardProvider(gameInstance.getRepository(), gameInstance.getId()));
    }

    /// Queues an asset check with a fresh asset index for the supplied instance.
    /// The progress dialog does not permit cancellation.
    public static void updateGameAssets(HMCLGameInstance gameInstance) {
        Task<?> task = new GameAssetDownloadTask(
                gameInstance.getRepository().getDependency(),
                gameInstance.getResolvedManifest(),
                GameAssetDownloadTask.DOWNLOAD_INDEX_FORCIBLY,
                true);
        Controllers.taskDialog(task, i18n("instance.manage.redownload_assets_index"), TaskCancellationAction.NO_CANCEL);
    }

    public static void cleanInstance(HMCLGameInstance gameInstance) {
        try {
            gameInstance.getRepository().clean(gameInstance.getId());
        } catch (IOException e) {
            LOG.warning("Unable to clean game directory", e);
        }
    }

    /// Lists every modpack-update backup directory below a repository backup root, newest first.
    ///
    /// Backups whose owning instance was renamed or deleted keep their original directory name;
    /// listing the whole backup root keeps such orphaned backups manageable.
    ///
    /// @param repository the repository whose backup root should be listed
    /// @return every backup directory ordered newest first
    /// @throws IOException if the backup root cannot be listed
    public static @Unmodifiable List<Path> listAllModpackBackups(HMCLGameRepository repository) throws IOException {
        Path backupRoot = repository.getBaseDirectory().resolve("backup");
        if (!Files.isDirectory(backupRoot)) {
            return List.of();
        }
        try (Stream<Path> stream = Files.list(backupRoot)) {
            return stream
                    .filter(Files::isDirectory)
                    .sorted(Comparator.comparingLong((Path path) -> {
                        try {
                            return Files.getLastModifiedTime(path).toMillis();
                        } catch (IOException e) {
                            return 0L;
                        }
                    }).reversed())
                    .toList();
        }
    }

    /// Computes the total size of regular files below a backup directory for display.
    public static long backupDirectorySize(Path directory) {
        try (var stream = Files.walk(directory)) {
            return stream.filter(Files::isRegularFile)
                    .mapToLong(path -> FileUtils.size(path))
                    .sum();
        } catch (IOException e) {
            return 0L;
        }
    }

    /// One modpack update backup directory together with its total regular-file size.
    ///
    /// @param directory the backup directory
    /// @param size      the total size in bytes of regular files below the directory
    private record ModpackBackup(Path directory, long size) {
    }

    /// Lists supplied backup directories together with their sizes without blocking the caller thread.
    ///
    /// @param directories the backup directories to measure
    /// @return the backups ordered as supplied with their computed sizes
    private static @Unmodifiable List<ModpackBackup> listModpackBackupsWithSizes(@Unmodifiable List<Path> directories) {
        List<ModpackBackup> backups = new ArrayList<>(directories.size());
        for (Path directory : directories) {
            backups.add(new ModpackBackup(directory, backupDirectorySize(directory)));
        }
        return List.copyOf(backups);
    }

    /// Lets the user pick every modpack-update backup of a repository and delete the selected ones.
    ///
    /// This repository-wide entry also covers backups whose owning instance was renamed before the
    /// rename migration existed or was deleted in the meantime.
    ///
    /// @param repository the repository whose backups should be cleaned
    public static void cleanAllModpackBackups(HMCLGameRepository repository) {
        Task.supplyAsync(Schedulers.io(), () -> listModpackBackupsWithSizes(listAllModpackBackups(repository)))
                .whenCompleteAsync(Schedulers.javafx(), (backups, exception) -> {
                    if (exception != null) {
                        LOG.warning("Unable to list modpack backups", exception);
                        Controllers.dialog(i18n("message.failed"), i18n("message.error"), MessageDialogPane.MessageType.ERROR);
                        return;
                    }
                    if (backups.isEmpty()) {
                        Controllers.dialog(i18n("instance.manage.clean_backups.empty"), i18n("instance.manage.clean_backups"), MessageDialogPane.MessageType.INFO);
                        return;
                    }

                    PromptDialogPane.Builder builder = new PromptDialogPane.Builder(
                            i18n("instance.manage.clean_backups"),
                            (questions, handler) -> {
                                // questions[0] 是提示项，其余依次对应 backups。
                                List<Path> selected = new ArrayList<>();
                                for (int i = 1; i < questions.size(); i++) {
                                    if (Boolean.TRUE.equals(questions.get(i).getValue())) {
                                        selected.add(backups.get(i - 1).directory());
                                    }
                                }
                                if (selected.isEmpty()) {
                                    handler.resolve();
                                    return;
                                }
                                Task.supplyAsync(Schedulers.io(), () -> {
                                            List<Path> failed = new ArrayList<>();
                                            for (Path backup : selected) {
                                                try {
                                                    FileUtils.deleteDirectory(backup);
                                                } catch (IOException e) {
                                                    failed.add(backup);
                                                    LOG.warning("Failed to delete modpack backup " + backup, e);
                                                }
                                            }
                                            return failed;
                                        })
                                        .whenCompleteAsync(Schedulers.javafx(), (failed, failure) -> {
                                            if (failure != null || !failed.isEmpty()) {
                                                handler.reject(i18n("instance.manage.clean_backups.failed") + "\n" + String.join(",\n", failed.stream().map(FileUtils::getName).toList()));
                                            } else {
                                                handler.resolve();
                                            }
                                        }).start();
                            });
                    builder.addQuestion(new PromptDialogPane.Builder.HintQuestion(i18n("instance.manage.clean_backups.hint")));
                    for (ModpackBackup backup : backups) {
                        String label = FileUtils.getName(backup.directory())
                                + " (" + FileUtils.parseFileSize(backup.size()) + ")";
                        builder.addQuestion(new PromptDialogPane.Builder.BooleanQuestion(label, false));
                    }
                    Controllers.prompt(builder);
                }).start();
    }

    @SafeVarargs
    public static void generateLaunchScript(HMCLGameInstance gameInstance, Consumer<LauncherHelper>... injecters) {
        ensureSelectedAccount(account -> {
            Path runDirectory = gameInstance.getRunDirectory();
            FileChooser chooser = new FileChooser();
            if (Files.isDirectory(runDirectory))
                chooser.setInitialDirectory(runDirectory.toFile());
            chooser.setTitle(i18n("instance.launch_script.save"));
            if (SystemInfo.CURRENT_OS == OperatingSystem.MACOS) {
                chooser.getExtensionFilters().add(
                        new FileChooser.ExtensionFilter(i18n("extension.command"), "*.command")
                );
            }
            chooser.getExtensionFilters().add(SystemInfo.CURRENT_OS == OperatingSystem.WINDOWS
                    ? new FileChooser.ExtensionFilter(i18n("extension.bat"), "*.bat")
                    : new FileChooser.ExtensionFilter(i18n("extension.sh"), "*.sh"));
            chooser.getExtensionFilters().add(new FileChooser.ExtensionFilter(i18n("extension.ps1"), "*.ps1"));
            Path file = Controllers.showSaveDialog(chooser);
            if (file != null) {
                if (!isValidScriptExtension(FileUtils.getExtension(file))) {
                    String defaultExt = getDefaultScriptExtension();
                    file = file.resolveSibling(file.getFileName().toString() + "." + defaultExt);
                }

                LauncherHelper launcherHelper = new LauncherHelper(gameInstance, account);
                for (Consumer<LauncherHelper> injecter : injecters) {
                    injecter.accept(launcherHelper);
                }
                launcherHelper.makeLaunchScript(file);
            }
        });
    }

    private static boolean isValidScriptExtension(String ext) {
        if (SystemInfo.CURRENT_OS == OperatingSystem.WINDOWS) {
            return ext.equalsIgnoreCase("bat") || ext.equalsIgnoreCase("ps1");
        }
        return ext.equalsIgnoreCase("sh") || ext.equalsIgnoreCase("bash") || ext.equalsIgnoreCase("command") || ext.equalsIgnoreCase("ps1");
    }

    private static String getDefaultScriptExtension() {
        return switch (SystemInfo.CURRENT_OS) {
            case WINDOWS -> "bat";
            case MACOS -> "command";
            default -> "sh";
        };
    }

    /// Launches the given instance after ensuring that an account is selected.
    ///
    /// If `gameInstance` is `null`, an error dialog is shown and no account selection or launch is
    /// attempted.
    ///
    /// @param gameInstance the instance to launch, or `null` when no instance is available
    /// @param injecters callbacks that configure the launcher before launch
    @SafeVarargs
    public static void launch(@Nullable HMCLGameInstance gameInstance, Consumer<LauncherHelper>... injecters) {
        if (gameInstance == null) {
            JFXButton gotoDownload = new JFXButton(i18n("instance.empty.launch.goto_download"));
            gotoDownload.getStyleClass().add("dialog-accept");
            gotoDownload.setOnAction(e -> Controllers.navigate(Controllers.getDownloadPage()));

            Controllers.confirmAction(i18n("instance.empty.launch"), i18n("launch.failed"),
                    MessageDialogPane.MessageType.ERROR,
                    gotoDownload,
                    null);
            return;
        }

        ensureSelectedAccount(account -> {
            LauncherHelper launcherHelper = new LauncherHelper(gameInstance, account);
            for (Consumer<LauncherHelper> injecter : injecters) {
                injecter.accept(launcherHelper);
            }
            launcherHelper.launch();
        });
    }

    public static void testGame(HMCLGameInstance gameInstance) {
        launch(gameInstance, LauncherHelper::setTestMode);
    }

    public static void launchAndEnterWorld(HMCLGameInstance gameInstance, String worldFolderName) {
        launch(gameInstance, launcherHelper ->
                launcherHelper.setQuickPlayOption(new QuickPlayOption.SinglePlayer(worldFolderName)));
    }

    public static void launchAndEnterServer(@Nullable HMCLGameInstance gameInstance, @Nullable String ip) {
        launch(gameInstance, launcherHelper ->
                launcherHelper.setQuickPlayOption(new QuickPlayOption.MultiPlayer(ip)));
    }

    public static void generateLaunchScriptForQuickEnterWorld(HMCLGameInstance gameInstance, String worldFolderName) {
        generateLaunchScript(gameInstance, launcherHelper ->
                launcherHelper.setQuickPlayOption(new QuickPlayOption.SinglePlayer(worldFolderName)));
    }

    public static void generateLaunchScriptForQuickConnectServer(HMCLGameInstance gameInstance, String ip) {
        generateLaunchScript(gameInstance, launcherHelper ->
                launcherHelper.setQuickPlayOption(new QuickPlayOption.MultiPlayer(ip)));
    }

    private static void ensureSelectedAccount(Consumer<Account> action) {
        Account account = Accounts.getSelectedAccount();
        if (SettingsManager.isNewlyCreated() && !AuthlibInjectorServers.getServers().isEmpty() &&
                !(account instanceof AuthlibInjectorAccount && AuthlibInjectorServers.getServers().contains(((AuthlibInjectorAccount) account).getServer()))) {
            CreateAccountPane dialog = new CreateAccountPane(AuthlibInjectorServers.getServers().iterator().next());
            dialog.addEventHandler(DialogCloseEvent.CLOSE, e -> {
                Account newAccount = Accounts.getSelectedAccount();
                if (newAccount == null) {
                    // user cancelled operation
                } else {
                    Platform.runLater(() -> action.accept(newAccount));
                }
            });
            Controllers.dialog(dialog);
        } else if (account == null) {
            CreateAccountPane dialog = new CreateAccountPane();
            dialog.addEventHandler(DialogCloseEvent.CLOSE, e -> {
                Account newAccount = Accounts.getSelectedAccount();
                if (newAccount == null) {
                    // user cancelled operation
                } else {
                    Platform.runLater(() -> action.accept(newAccount));
                }
            });
            Controllers.dialog(dialog);
        } else {
            action.accept(account);
        }
    }

    public static void modifyGlobalSettings(HMCLGameRepository repository) {
        Controllers.getSettingsPage().showGameSettings(repository);
        Controllers.navigate(Controllers.getSettingsPage());
    }

    public static void modifyGameSettings(HMCLGameInstance gameInstance) {
        Controllers.getGameInstancePage().setInstance(gameInstance.getId(), gameInstance.getRepository());
        Controllers.getGameInstancePage().showInstanceSettings();
        // VersionPage.loadVersion will be invoked after navigation
        Controllers.navigate(Controllers.getGameInstancePage());
    }

}
