// SPDX-FileCopyrightText: Copyright (C) 2026 The HMCL Authors
// SPDX-License-Identifier: GPL-3.0-or-later WITH AdditionRef-HMCL
package org.jackhuang.hmcl.ui.instances;

import org.jackhuang.hmcl.modpack.ModpackUpdateTask;
import org.jetbrains.annotations.NotNullByDefault;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/// Tests modpack backup cleanup helpers.
@NotNullByDefault
public final class InstancesTest {

    /// Matches only numeric suffixes so hyphenated instance ids cannot claim each other's backups.
    @Test
    public void testIsBackupNameForInstance() {
        assertTrue(ModpackUpdateTask.isBackupNameForInstance("foo-123", "foo"));
        assertTrue(ModpackUpdateTask.isBackupNameForInstance("foo-bar-123", "foo-bar"));
        assertFalse(ModpackUpdateTask.isBackupNameForInstance("foo-bar-123", "foo"));
        assertFalse(ModpackUpdateTask.isBackupNameForInstance("foo-", "foo"));
        assertFalse(ModpackUpdateTask.isBackupNameForInstance("foo-12a", "foo"));
    }
}
