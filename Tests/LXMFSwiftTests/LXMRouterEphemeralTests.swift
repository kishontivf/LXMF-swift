// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMRouterEphemeralTests.swift
//  LXMFSwiftTests
//
//  An ephemeral message (as the host's `setEphemeralPolicy` decides) lives in memory only: no row,
//  and no ID in `local_deliveries`. A host's frequent control traffic wrote 4–8 GB a day otherwise.
//

import XCTest
@testable import LXMFSwift
import ReticulumSwift

final class LXMRouterEphemeralTests: XCTestCase {
    private static let ephemeralField: UInt8 = 0xC0

    // MARK: - Helpers

    private func makeRouter(identity: Identity) async throws -> (router: LXMRouter, directory: URL) {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("lxmf-ephemeral-tests-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        addTeardownBlock { try? FileManager.default.removeItem(at: directory) }
        let router = try await LXMRouter(identity: identity,
                                         databasePath: directory.appendingPathComponent("lxmf.db").path)
        await router.setEphemeralPolicy { (fields: [UInt8: Any]?) in
            fields?[Self.ephemeralField] != nil
        }
        return (router, directory)
    }

    private func makeEphemeralMessage(from source: Identity, to recipient: Identity) throws -> LXMessage {
        let destination = Destination.hash(identity: recipient, appName: "lxmf", aspects: ["delivery"])
        var message = LXMessage(destinationHash: destination,
                                sourceIdentity: source,
                                content: Data(),
                                title: Data(),
                                fields: [Self.ephemeralField: ["id", "signal"] as [Any]],
                                desiredMethod: .direct)
        _ = try message.pack()
        return message
    }

    private func makeDatabase(in directory: URL) throws -> LXMFDatabase {
        try LXMFDatabase(path: directory.appendingPathComponent("lxmf.db").path)
    }

    // MARK: - Inbound

    func testDeliverShouldNotStoreAnEphemeralMessage() async throws {
        // given
        let me = Identity(), peer = Identity()
        let (router, directory) = try await makeRouter(identity: me)
        await router.registerIdentity(peer)
        let message = try makeEphemeralMessage(from: peer, to: me)

        // when
        let outcome = await router.deliver(try XCTUnwrap(message.packed), method: .direct)

        // then
        XCTAssertEqual(outcome, .accepted)
        let stored = try await makeDatabase(in: directory).getMessage(id: message.hash)
        XCTAssertNil(stored)
    }

    func testDeliverShouldNotWriteTheIDOfAnEphemeralMessage() async throws {
        // given
        let me = Identity(), peer = Identity()
        let (router, directory) = try await makeRouter(identity: me)
        await router.registerIdentity(peer)
        let message = try makeEphemeralMessage(from: peer, to: me)

        // when
        await router.deliver(try XCTUnwrap(message.packed), method: .direct)
        await router.persistDeliveredTransientIDsIfDirty()
        await router.flushPendingLocalDeliveries()

        // then
        let written = LXMRouter.loadLocalDeliveries(from: directory.appendingPathComponent("local_deliveries").path)
        XCTAssertNil(written[message.hash])
    }

    func testDeliverShouldDropARepeatOfAnEphemeralMessage() async throws {
        // given
        let me = Identity(), peer = Identity()
        let (router, _) = try await makeRouter(identity: me)
        await router.registerIdentity(peer)
        let packed = try XCTUnwrap(try makeEphemeralMessage(from: peer, to: me).packed)
        await router.deliver(packed, method: .direct)

        // when
        let repeated = await router.deliver(packed, method: .direct)

        // then
        XCTAssertEqual(repeated, .duplicate)
    }

    /// A sender whose proof got lost retries for up to `MAX_OUTBOUND_AGE`; none of those repeats may
    /// be applied again.
    func testDeliverShouldDropARepeatOfAnEphemeralMessageWhileItsSenderMayStillRetry() async throws {
        // given
        let me = Identity(), peer = Identity()
        let (router, _) = try await makeRouter(identity: me)
        await router.registerIdentity(peer)
        let message = try makeEphemeralMessage(from: peer, to: me)
        await router._rememberEphemeralDeliveryForTesting(message.hash,
                                                          at: Date().addingTimeInterval(-LXMRouter.MAX_OUTBOUND_AGE + 60))

        // when
        let repeated = await router.deliver(try XCTUnwrap(message.packed), method: .direct)

        // then
        XCTAssertEqual(repeated, .duplicate)
    }

    func testDeliverShouldRenewTheIDOfAnEphemeralMessageOnARepeat() async throws {
        // given
        let me = Identity(), peer = Identity()
        let (router, _) = try await makeRouter(identity: me)
        await router.registerIdentity(peer)
        let message = try makeEphemeralMessage(from: peer, to: me)
        await router._rememberEphemeralDeliveryForTesting(message.hash, at: Date().addingTimeInterval(-60))
        let repeatedAt = Date()

        // when
        await router.deliver(try XCTUnwrap(message.packed), method: .direct)

        // then
        let remembered = await router._ephemeralDeliveryDateForTesting(message.hash)
        let rememberedAt = try XCTUnwrap(remembered)
        XCTAssertGreaterThanOrEqual(rememberedAt, repeatedAt)
    }

    func testDeliverShouldAcceptARepeatOfAnEphemeralMessageOnceItsIDExpired() async throws {
        // given
        let me = Identity(), peer = Identity()
        let (router, _) = try await makeRouter(identity: me)
        await router.registerIdentity(peer)
        let message = try makeEphemeralMessage(from: peer, to: me)
        await router._rememberEphemeralDeliveryForTesting(message.hash,
                                                          at: Date().addingTimeInterval(-LXMRouter.EPHEMERAL_ID_EXPIRY - 1))

        // when
        let repeated = await router.deliver(try XCTUnwrap(message.packed), method: .direct)

        // then
        XCTAssertEqual(repeated, .accepted)
    }

    // MARK: - Outbound

    func testHandleOutboundShouldNotStoreAnEphemeralMessage() async throws {
        // given
        let me = Identity()
        let (router, directory) = try await makeRouter(identity: me)
        var message = try makeEphemeralMessage(from: me, to: Identity())

        // when
        try await router.handleOutbound(&message)

        // then
        let stored = try await makeDatabase(in: directory).getMessage(id: message.hash)
        XCTAssertNil(stored)
    }

    func testPersistPendingStateShouldNotStoreAnEphemeralMessage() async throws {
        // given
        let me = Identity()
        let (router, _) = try await makeRouter(identity: me)
        var message = try makeEphemeralMessage(from: me, to: Identity())
        message.state = .outbound
        await router._enqueuePendingForTesting(message)

        // when
        let saved = await router.persistPendingState()

        // then
        XCTAssertEqual(saved, 0)
    }
}
