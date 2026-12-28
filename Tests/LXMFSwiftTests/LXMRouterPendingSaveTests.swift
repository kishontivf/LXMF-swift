// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMRouterPendingSaveTests.swift
//  LXMFSwiftTests
//
//  `processOutbound` runs every second and ends with `persistPendingState`. Saving every queued
//  message on every pass wrote about 20 KB a second per message, 1.8 GB for one stuck for 24 h.
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

final class LXMRouterPendingSaveTests: XCTestCase {

    // MARK: - Helpers

    private func makeRouter(identity: Identity) async throws -> LXMRouter {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-pending-save-tests-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        addTeardownBlock { try? FileManager.default.removeItem(at: directory) }
        return try await LXMRouter(identity: identity,
                                   databasePath: directory.appendingPathComponent("lxmf.db").path)
    }

    private func makeQueuedMessage(from source: Identity) throws -> LXMessage {
        let destination = Destination.hash(identity: Identity(), appName: "lxmf", aspects: ["delivery"])
        var message = LXMessage(destinationHash: destination,
                                sourceIdentity: source,
                                content: Data("queued".utf8),
                                title: Data(),
                                fields: nil,
                                desiredMethod: .direct)
        _ = try message.pack()
        message.state = .outbound
        return message
    }

    // MARK: - Tests

    func testPersistPendingStateShouldNotSaveAMessageThatDidNotChangeSinceItsLastSave() async throws {
        // given
        let me = Identity()
        let router = try await makeRouter(identity: me)
        await router._enqueuePendingForTesting(try makeQueuedMessage(from: me))
        await router.persistPendingState()

        // when
        let saved = await router.persistPendingState()

        // then
        XCTAssertEqual(saved, 0)
    }

    func testPersistPendingStateShouldSaveAMessageAgainWhenItsStateChanged() async throws {
        // given
        let me = Identity()
        let router = try await makeRouter(identity: me)
        let message = try makeQueuedMessage(from: me)
        await router._enqueuePendingForTesting(message)
        await router.persistPendingState()
        await router.cancelOutbound(message.hash)

        // when
        let saved = await router.persistPendingState()

        // then
        XCTAssertEqual(saved, 1)
    }
}
