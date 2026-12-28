// Copyright (c) 2026 Torlando Tech LLC.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//
//  LXMRouter.swift
//  LXMFSwift
//
//  LXMF message router with in-memory queues, outbound processing, and delivery callbacks.
//  Matches Python LXMF LXMRouter pattern for message routing and delivery.
//
//  Reference: LXMF/LXMRouter.py
//  - handleOutbound: lines 1627-1672
//  - lxmfDelivery: lines 1714-1799
//  - processOutbound: lines 2496-2700
//

import Foundation
import Dispatch
import CryptoKit
import ReticulumSwift
import os.log

private let routerLogger = Logger(subsystem: "net.reticulum.lxmf", category: "LXMRouter")

/// Why a delivered message did not, or did, reach the store. Distinguishes a policy rejection
/// from every other failure because only a policy rejection withholds the delivery proof:
/// the sender should see an unreachable peer, not a confirmed delivery.
public enum LXDeliveryOutcome: Sendable, Equatable {
    case accepted
    case duplicate
    case rejectedByPolicy
    case rejected
}

/// Host-supplied admission rule, consulted after signature validation and before dedup and
/// storage. `nil` admits everything (python parity). Python LXMF checks its `ignored_list` at
/// this point; see port-deviations.md.
public typealias LXDeliveryPolicy = @Sendable (_ sourceHash: Data, _ fields: [UInt8: Any]?) async -> Bool

/// FORK ADDITION. Host-supplied rule that marks a message ephemeral from its fields: the router keeps
/// it in memory only, with no row and no ID in `local_deliveries`. See port-deviations.md.
public typealias LXEphemeralPolicy = @Sendable (_ fields: [UInt8: Any]?) -> Bool

/// LXMF message router actor.
///
/// Manages outbound message queues, processes delivery attempts, handles incoming messages,
/// and invokes delegate callbacks. Uses in-memory arrays as primary queue with database persistence.
///
/// Queue pattern (from research):
/// - In-memory arrays (pendingOutbound, failedOutbound) are PRIMARY
/// - Database provides persistence across restarts
/// - Load from database on startup
/// - Persist changes async (non-blocking)
public actor LXMRouter {

    // MARK: - Constants

    /// Unproven sends allowed over ONE route before that route is thrown away and the budget
    /// resets. No longer the point at which a message is abandoned — see the
    /// `deliveryAttempts >= MAX_DELIVERY_ATTEMPTS` branch in `processOutbound`, where
    /// `MAX_OUTBOUND_AGE` is now the only terminal bound.
    public static let MAX_DELIVERY_ATTEMPTS = 8

    /// Minimum gap between clearing the same destination's path. Long enough that a re-learned
    /// route gets a real chance to prove itself, short enough that a genuinely dead route is
    /// re-cleared promptly once the cooldown lapses.
    public static let PATH_INVALIDATION_COOLDOWN: TimeInterval = 30

    /// First retry delay, doubled on each successive failure by `retryBackoff(step:)`.
    public static let RETRY_BACKOFF_BASE: TimeInterval = 2

    /// Ceiling for the exponential retry backoff. Also the pause after a whole route is written
    /// off, so a dead contact settles at one attempt per five minutes.
    public static let RETRY_BACKOFF_CAP: TimeInterval = 300

    /// Pause after a route absorbs a full attempt budget without proof. Long enough that a dead
    /// contact costs almost nothing (a `.direct` retry can block the pass for up to
    /// LINK_ESTABLISHMENT_TIMEOUT, so these must stay rare), short enough that a peer which comes
    /// back into range is picked up within minutes rather than hours.
    public static let UNPROVEN_ROUTE_RETRY_WAIT: TimeInterval = 300

    /// After this many failed delivery attempts to a still-undelivered peer, demote its path
    /// to `unresponsive` so the path table can fail over to an alternative interface (e.g. a
    /// half-dead direct MPC session → a TCP route) when the next announce arrives. Fires once,
    /// well before MAX_DELIVERY_ATTEMPTS, so the remaining attempts can use the new path.
    public static let PATH_DEMOTE_ATTEMPTS = 3

    /// Maximum delivery attempts without path before requesting path
    public static let MAX_PATHLESS_TRIES = 4

    /// Time to wait after requesting path before next attempt
    public static let PATH_REQUEST_WAIT: TimeInterval = 15

    /// Interval between outbound processing cycles
    public static let PROCESSING_INTERVAL: TimeInterval = 1

    /// Wait between re-send attempts for a sent-but-unproven message (python
    /// `LXMRouter.DELIVERY_RETRY_WAIT`, LXMRouter.py:32). An opportunistic / direct
    /// small-packet message stays in `pendingOutbound` after it reaches `.sent` and is
    /// re-sent on this cadence — earning a fresh delivery proof each time — until the
    /// proof advances it to `.delivered` or `MAX_DELIVERY_ATTEMPTS` fails it. `nextDeliveryAttempt`
    /// gates the re-send so the 1s processing loop can't turn this into a per-second storm.
    public static let DELIVERY_RETRY_WAIT: TimeInterval = 10

    /// Baseline message expiry — matches python LXMRouter.MESSAGE_EXPIRY (30 days).
    public static let MESSAGE_EXPIRY: TimeInterval = 30 * 24 * 60 * 60

    /// Duplicate-delivery cache retention. Matches python's locally_delivered_transient_ids
    /// window of MESSAGE_EXPIRY*6 (~180 days) — NOT 1 hour; too short a window would
    /// re-accept a duplicate once it expired. The cache is persisted across restarts (see
    /// local_deliveries), mirroring python (LXMRouter.py:956-961).
    public static let DUPLICATE_CACHE_EXPIRY: TimeInterval = MESSAGE_EXPIRY * 6

    /// FORK ADDITION. How long a received ephemeral message's ID is kept in memory, renewed on each
    /// repeat. A sender whose proof got lost retries for up to `MAX_OUTBOUND_AGE`, so the ID lasts as long.
    public static let EPHEMERAL_ID_EXPIRY: TimeInterval = MAX_OUTBOUND_AGE

    /// Maximum age (seconds) for pending outbound messages before marking as failed.
    /// Prevents crash loops from stuck messages that can never be delivered.
    /// Set high (24h) to avoid prematurely failing messages on slow mesh networks.
    public static let MAX_OUTBOUND_AGE: TimeInterval = 86400  // 24 hours

    // MARK: - Properties

    /// Local identity for signing outbound messages
    public let identity: Identity

    /// Database for message persistence
    internal let database: LXMFDatabase

    /// In-memory pending outbound queue (PRIMARY).
    /// `internal` (not `private`) so cross-file extensions in this module
    /// can read/mutate it — specifically `LXMRouter+Propagation.swift`'s
    /// `handlePropagationSignalingPacket` needs to flip the most recent
    /// in-flight propagated message to `.rejected` when the propagation
    /// node sends `LXMPeer.ERROR_INVALID_STAMP` over the link's packet
    /// callback.
    internal var pendingOutbound: [LXMessage] = []

    /// In-memory failed outbound queue
    private var failedOutbound: [LXMessage] = []

    /// Duplicate detection cache: transient ID -> timestamp
    /// Transient ID is message.hash (32 bytes)
    /// Persisted across restarts (see local_deliveries) to prevent re-processing duplicates.
    var deliveredTransientIDs: [Data: Date] = [:]

    /// Path to the persisted duplicate-delivery cache (`<db-dir>/local_deliveries`),
    /// mirroring python's `<storagepath>/local_deliveries`. nil for in-memory test DBs.
    private var localDeliveriesPath: String?

    /// Set when `deliveredTransientIDs` changed since the last persist. Python adds to
    /// the cache in-memory on each delivery (LXMRouter.py:1806) and persists only on the
    /// periodic maintenance cycle (:1365), after a propagation sync (:1588), and on exit
    /// (`exit_handler`) — NOT per delivery. This flag drives that same cadence here so a
    /// per-message DB-save failure can't durably blacklist a hash (the in-memory entry
    /// is lost on restart, as in python, giving the sender a retry).
    private var deliveredCacheDirty = false

    /// Serial queue for persisting `local_deliveries` OFF the actor's executor (see
    /// port-deviations.md). Writes are enqueued in order, so the most-recent snapshot
    /// always wins the atomic write; the actor isn't blocked on disk I/O per message.
    private let localDeliveriesWriteQueue = DispatchQueue(
        label: "net.reticulum.lxmf.local-deliveries", qos: .utility
    )

    /// Cached stamp costs from announces: destination_hash -> (timestamp, cost)
    public var outboundStampCosts: [Data: (Date, Int)] = [:]

    /// Reentrancy guard for processOutbound
    public var processingOutbound: Bool = false

    /// Consecutive no-path reschedules per message hash, driving the exponential backoff in
    /// `rescheduleWithoutPath`. Held beside the queue rather than as a field on `LXMessage`
    /// because that struct is persisted — a new field would change the stored format for a
    /// value that is meaningless across a restart anyway. Pruned to the queue each pass.
    private var pathlessBackoffSteps: [Data: Int] = [:]

    /// FORK ADDITION. What each queued message's row held when `persistPendingState` last saved it.
    /// A message waiting unchanged is then not written again on every pass. Pruned to the queue.
    private var lastSavedOutbound: [Data: StoredOutboundState] = [:]

    /// Hashes of messages parked after their route was written off, waiting out
    /// `UNPROVEN_ROUTE_RETRY_WAIT`. Released early by `wakeMessagesWithFreshPath` once a usable
    /// path exists. Pruned to the live queue on every pass.
    private var awaitingFreshPath: Set<Data> = []

    /// When each destination's path was last cleared by `invalidateUnprovenPath`, so the clear →
    /// stale-relearn → clear loop is damped. Bounded by contact count, not queue depth.
    private var lastPathInvalidation: [Data: Date] = [:]

    /// [TEMPORARY] Last `[QUEUE]` summary emitted, and when — so the 1s processing loop logs on CHANGE
    /// rather than on every tick. A steady queue that is genuinely stuck still gets a
    /// heartbeat via `queueSummaryHeartbeat`. See `LXMRouter+NetworkDiagnostics.swift`.
    var lastQueueSummary: String = ""
    var lastQueueSummaryAt: ContinuousClock.Instant = .now

    /// Flag to stop the processing loop (for shutdown)
    private var isShutdown: Bool = false

    /// Delegate for message callbacks (wrapper holds weak reference to delegate)
    public var delegateWrapper: DelegateWrapper?

    /// Transport for message delivery (optional, set via setTransport)
    public var transport: ReticulumTransport?

    /// Path table for route lookup (accessed via transport)
    public var pathTable: PathTable?

    /// Active and pending links for direct delivery
    public var deliveryLinks: [Data: Link] = [:]

    /// A delivery link's handshake that failed on its watcher task, held until the next attempt for
    /// that destination consumes it — so the failure bills the attempt exactly as the old inline wait did.
    var linkEstablishmentFailures: [Data: LXMFError] = [:]

    /// Map outbound resource hash → message hash for delivery confirmation.
    /// When RESOURCE_PRF is received, we look up the message hash here to mark it delivered.
    public var pendingResourceDeliveries: [Data: Data] = [:]

    /// Outbound resource hashes that correspond to PROPAGATED messages.
    ///
    /// Membership in this set causes `handleResourceTransferComplete` to
    /// treat RESOURCE_PRF as "propagation node accepted the upload" rather
    /// than "recipient acked delivery". The end-state distinction matches
    /// python `LXMessage.__mark_propagated` (LXMF/LXMessage.py:568-578)
    /// which caps PROPAGATED at `state = SENT`, vs `__mark_delivered`
    /// (LXMessage.py:556-566) which advances OPP/DIRECT to DELIVERED.
    /// Without this set, large PROPAGATED messages (which use Resource
    /// transfer rather than the small-packet path at
    /// LXMRouter+Propagation.swift:173-216) incorrectly advance to
    /// DELIVERED in the iOS UI — the sender NEVER learns when the
    /// recipient syncs the message down from the propagation node, so
    /// claiming "delivered" is a false positive.
    public var pendingPropagationResources: Set<Data> = []

    /// FIFO of message hashes for currently in-flight PROPAGATED sends.
    ///
    /// Populated at the top of `sendPropagated` (before any `await`)
    /// and drained when the send concludes — success (proof received
    /// for the small-packet path; RESOURCE_PRF → `handlePropagationAccepted`
    /// for the resource path), timeout, or failure.
    ///
    /// Required because `handlePropagationSignalingPacket` (the
    /// `ERROR_INVALID_STAMP` handler) historically scanned
    /// `pendingOutbound` for the most-recent entry with
    /// `state == .sending`, but that scan is **structurally dead**:
    ///
    ///   - Small-packet path: `processOutbound` copies the message
    ///     (`var msg = pendingOutbound[i]`), calls `sendPropagated`,
    ///     and writes the copy back only AFTER the call returns.
    ///     During the 15s `waitForPacketProof` window — exactly when
    ///     a STAMP rejection signal would arrive — `pendingOutbound[i].state`
    ///     is still `.outbound`. The scan matches nothing.
    ///   - Resource path: `pendingOutbound[i] = msg` runs synchronously
    ///     and then `indicesToRemove` fires at end of the iteration.
    ///     The PN's async signal arrives AFTER the slot is removed.
    ///     The scan matches nothing.
    ///
    /// FIFO of message hashes survives both async windows because it's
    /// actor-isolated state mutated outside the per-send `var msg`
    /// copy lifecycle. The handler pops the OLDEST hash (FIFO
    /// `removeFirst`, not LIFO `popLast`) because the propagation
    /// node evaluates uploaded messages' stamps in arrival order —
    /// so the first ERROR_INVALID_STAMP signal corresponds to the
    /// first (oldest) in-flight send. Looks the popped hash up by
    /// HASH (stable across async boundaries) in `pendingOutbound`
    /// AND falls through to a DB-only update when the message has
    /// already been removed (resource path), so neither path silently
    /// drops the rejection.
    public var pendingPropagationSends: [Data] = []

    /// Message hashes that received an `ERROR_INVALID_STAMP` signal
    /// while their send was in flight. Consulted by `sendPropagated`
    /// at the end of the small-packet branch (after the proof wait)
    /// to abort with `.rejected` instead of the normal `.sent` /
    /// `.outbound` outcome. Set membership is the one signal that
    /// races against `pendingOutbound[i] = msg` writeback after a
    /// successful proof — without it, a PN that both rejects-the-stamp
    /// AND fires-a-late-proof (unlikely but possible) would leave the
    /// message recorded `.sent` despite the rejection.
    public var pendingPropagationRejections: Set<Data> = []

    /// Active propagation links (separate cache from delivery links)
    public var propagationLinks: [Data: Link] = [:]

    /// Outbound propagation node hash (16 bytes).
    /// When set, .propagated delivery sends messages to this node.
    public var outboundPropagationNode: Data?

    /// Cross-actor setter for `outboundPropagationNode`. Convenience
    /// wrapper so callers don't need `await router.outboundPropagationNode = ...`
    /// (which is not currently allowed for actor-isolated `var`s from
    /// outside the actor).
    public func setOutboundPropagationNode(_ destinationHash: Data?) {
        outboundPropagationNode = destinationHash
    }

    /// Cross-actor setter for `propagationStampCost`. Same rationale as
    /// `setOutboundPropagationNode` — exposed so test harnesses can pin
    /// the stamp cost manually instead of waiting for it to be derived
    /// from the propagation node's announce app-data.
    public func setPropagationStampCost(_ cost: Int) {
        propagationStampCost = cost
    }

    /// Stamp cost required by the selected propagation node.
    /// Set when selecting a propagation node (from PropagationNodeInfo.stampCost).
    /// 0 = no stamp work required (any 32-byte stamp accepted).
    public var propagationStampCost: Int = 0

    /// Current sync state for UI observation.
    public var syncState = PropagationTransferState()

    /// Registered delivery destinations
    public var deliveryDestinations: [Data: (Destination, Int?)] = [:]

    /// Ratchet manager for forward secrecy on inbound message decryption.
    /// Set from AppServices after enabling ratchets on the delivery destination.
    public var ratchetManager: RatchetManager?

    /// Identity recall cache: identity hash -> Identity
    /// Used to look up source identities for signature validation during unpack.
    /// Populated by registerIdentity() or from announces.
    private var identityCache: [Data: Identity] = [:]

    /// Whether to accept inbound messages whose signature could not be verified
    /// because the source identity is not yet known (`.sourceUnknown`).
    ///
    /// Default `false`: such messages are dropped before they touch the database
    /// or the delegate, because their `sourceHash` is unauthenticated and could
    /// be spoofed. The drop happens before dedup recording, so it is transient —
    /// once the source's identity is recalled (`registerIdentity`, typically from
    /// an announce) the sender's retry verifies and is accepted.
    ///
    /// Set to `true` (via `setAcceptUnverifiedMessages`) to restore Python LXMF's
    /// behaviour of accepting unknown-source messages and storing them marked
    /// unverified. A present but cryptographically invalid signature
    /// (`.signatureInvalid`) is always rejected regardless of this flag.
    /// See port-deviations.md.
    public private(set) var acceptUnverifiedMessages: Bool = false

    /// Configure whether unknown-source (unverified) inbound messages are
    /// accepted. See `acceptUnverifiedMessages`.
    public func setAcceptUnverifiedMessages(_ enabled: Bool) {
        acceptUnverifiedMessages = enabled
    }

    private var deliveryPolicy: LXDeliveryPolicy?

    public func setDeliveryPolicy(_ policy: LXDeliveryPolicy?) {
        deliveryPolicy = policy
    }

    private var ephemeralPolicy: LXEphemeralPolicy?

    /// FORK ADDITION. See `LXEphemeralPolicy`.
    public func setEphemeralPolicy(_ policy: LXEphemeralPolicy?) {
        ephemeralPolicy = policy
    }

    /// FORK ADDITION. IDs of received ephemeral messages, by arrival, kept for `EPHEMERAL_ID_EXPIRY`.
    private var ephemeralDeliveredIDs: [Data: Date] = [:]

    private func isEphemeral(_ message: LXMessage) -> Bool {
        ephemeralPolicy?(message.fields) ?? false
    }

    /// FORK ADDITION. Every message save goes through here, so an ephemeral message never reaches
    /// the database. A state update by hash alone needs no check: it finds no row and writes nothing.
    private func store(_ message: LXMessage) async throws {
        guard !isEphemeral(message) else { return }
        try await database.saveMessage(message)
    }

    private func hasDelivered(_ messageHash: Data) -> Bool {
        if deliveredTransientIDs[messageHash] != nil { return true }
        guard let deliveredAt = ephemeralDeliveredIDs[messageHash] else { return false }
        return Date().timeIntervalSince(deliveredAt) < Self.EPHEMERAL_ID_EXPIRY
    }

    private func rememberEphemeralDelivery(_ messageHash: Data) {
        let now = Date()
        ephemeralDeliveredIDs = ephemeralDeliveredIDs.filter { (entry: (key: Data, value: Date)) in
            now.timeIntervalSince(entry.value) < Self.EPHEMERAL_ID_EXPIRY
        }
        ephemeralDeliveredIDs[messageHash] = now
    }

    /// The proof is withheld only when the policy said no: a duplicate or a parse failure still
    /// proves, as python does, so a sender whose first proof was lost is not left retrying.
    public static func shouldProve(_ outcome: LXDeliveryOutcome) -> Bool {
        outcome != .rejectedByPolicy
    }

    // MARK: - Delegate Wrapper

    /// Wrapper for weak delegate reference in actor context.
    ///
    /// Swift actors can't directly hold weak references to @MainActor protocols,
    /// so we use a class wrapper to hold the weak reference.
    public class DelegateWrapper: @unchecked Sendable {
        public weak var delegate: LXMRouterDelegate?

        public init(delegate: LXMRouterDelegate) {
            self.delegate = delegate
        }
    }

    // MARK: - Initialization

    /// Create LXMF router.
    ///
    /// - Parameters:
    ///   - identity: Local identity for signing outbound messages
    ///   - databasePath: Path to SQLite database (use ":memory:" for testing)
    ///   - isSilentMessage: FORK ADDITION. Handed to this router's own store — see
    ///     ``LXMFDatabase/isSilentMessage``. The router is what saves an inbound message, so a host
    ///     that only configures its own `LXMFDatabase` on the same file configures the wrong one.
    /// - Throws: DatabaseError if database initialization fails
    public init(identity: Identity,
                databasePath: String,
                isSilentMessage: (@Sendable ([UInt8: Any]?) -> Bool)? = nil) async throws {
        self.identity = identity
        self.database = try LXMFDatabase(path: databasePath, isSilentMessage: isSilentMessage)

        // Persist the duplicate-delivery dedup next to the message DB so it survives a
        // process restart (python loads `<storagepath>/local_deliveries`, LXMRouter.py:212-216).
        // nil for `:memory:` test DBs. Loaded via a static helper because instance methods
        // can't be called until all stored properties are initialized.
        if databasePath != ":memory:" {
            let dir = (databasePath as NSString).deletingLastPathComponent
            if !dir.isEmpty {
                let path = (dir as NSString).appendingPathComponent("local_deliveries")
                self.localDeliveriesPath = path
                self.deliveredTransientIDs = Self.loadLocalDeliveries(from: path)
            }
        }

        // Load pending outbound from database (restore after crash/restart)
        // Wrapped in do/catch to prevent corrupt messages from crashing init
        do {
            let pending = try await database.loadPendingOutbound()
            self.pendingOutbound = pending
        } catch {
            routerLogger.warning("Failed to load pending outbound: \(error). Starting with empty queue.")
            self.pendingOutbound = []
        }

        // Load failed outbound from database
        do {
            let failed = try await database.loadFailedOutbound()
            self.failedOutbound = failed
        } catch {
            routerLogger.warning("Failed to load failed outbound: \(error). Starting with empty queue.")
            self.failedOutbound = []
        }

        // Start the outbound processing loop if there are pending messages
        if !pendingOutbound.isEmpty {
            routerLogger.info("Starting outbound processor with \(self.pendingOutbound.count) pending messages")
            Task {
                await processOutbound()
            }
        }
    }

    // MARK: - Delegate Management

    /// Set the router delegate.
    ///
    /// - Parameter delegate: Delegate to receive callbacks (held weakly)
    public func setDelegate(_ delegate: LXMRouterDelegate?) {
        if let delegate = delegate {
            self.delegateWrapper = DelegateWrapper(delegate: delegate)
        } else {
            self.delegateWrapper = nil
        }
    }

    // MARK: - Lifecycle Management

    /// Shutdown the router, stopping the processing loop.
    ///
    /// Call this when the router is no longer needed to clean up background tasks.
    public func shutdown() async {
        isShutdown = true
        // Flush the delivered-dedup cache before teardown so deliveries from the last
        // maintenance window (recordDelivered enqueues but persists only on the periodic
        // cycle) aren't dropped on a graceful stop — mirrors python flushing from its
        // exit_handler (LXMRouter.py:1365). Enqueue the latest snapshot, then await the
        // serial-queue barrier so the write reaches disk before the process tears down.
        persistDeliveredTransientIDsIfDirty()
        await flushPendingLocalDeliveries()
    }

    /// Restart the router after a shutdown.
    ///
    /// Call this after reconnection to re-enable message processing.
    /// The router must have a new transport set before calling this.
    public func restart() {
        isShutdown = false
    }

    // MARK: - Transport Management

    /// Set the transport for message delivery.
    ///
    /// - Parameter transport: ReticulumTransport instance for sending packets
    public func setTransport(_ transport: ReticulumTransport) async {
        self.transport = transport
        // Access path table from transport for route lookups
        self.pathTable = await transport.getPathTable()
    }

    /// Set the ratchet manager for forward secrecy on sync decryption.
    ///
    /// - Parameter manager: The ratchet manager (or nil to disable)
    public func setRatchetManager(_ manager: RatchetManager?) {
        self.ratchetManager = manager
    }

    // MARK: - Identity Management

    /// Register an identity for signature validation.
    ///
    /// When a message is received, the router looks up the source identity from
    /// this cache to validate the signature. Identities are typically registered
    /// from received announces.
    ///
    /// - Parameter identity: Identity to register
    public func registerIdentity(_ identity: Identity) {
        // Store under LXMF delivery destination hash (not raw identity hash)
        // This matches Python's Identity.recall() which uses destination hash
        let destHash = Destination.hash(identity: identity, appName: "lxmf", aspects: ["delivery"])
        identityCache[destHash] = identity
    }

    /// Recall an identity by its hash.
    ///
    /// - Parameter hash: Identity hash (16 bytes)
    /// - Returns: Identity if found in cache, nil otherwise
    public func recallIdentity(_ hash: Data) -> Identity? {
        return identityCache[hash]
    }

    // MARK: - Outbound Message Handling

    /// Handle outbound message.
    ///
    /// Sets state to OUTBOUND, packs the message (generates hash and signature),
    /// adds to pending queue, persists to database, and triggers processing.
    ///
    /// - Parameter message: Message to send (must have sourceIdentity)
    /// - Throws: LXMFError if packing fails
    ///
    /// Reference: Python LXMRouter.handle_outbound() lines 1627-1672
    public func handleOutbound(_ message: inout LXMessage) async throws {
        // Set state to OUTBOUND
        message.state = .outbound

        // Check for cached stamp cost for destination
        if let (_, _) = outboundStampCosts[message.destinationHash] {
            // TODO: Apply stamp cost from announce (deferred to stamping plan)
            // For now, messages are sent without stamps
        }

        // Pack message (generates hash and signature)
        if message.packed == nil {
            _ = try message.pack()
        }

        // Auto-fallback from opportunistic if message exceeds single-packet limit.
        // For opportunistic, the data sent is packed[DEST_LENGTH:] which must fit in a single
        // encrypted RNS packet. If too large, use the fallbackMethod (.direct or .propagated).
        // Reference: Python LXMessage.pack() lines 400-406
        if message.method == .opportunistic, let packed = message.packed {
            let packedPayloadSize = packed.count - (2 * LXMFConstants.DESTINATION_LENGTH + LXMFConstants.SIGNATURE_LENGTH)
            if packedPayloadSize > LXMFConstants.ENCRYPTED_PACKET_MAX_CONTENT {
                let fallback = message.fallbackMethod ?? .direct
                routerLogger.info("Message too large for opportunistic (\(packedPayloadSize) > \(LXMFConstants.ENCRYPTED_PACKET_MAX_CONTENT)), falling back to \(String(describing: fallback))")
                message.method = fallback
            } else {
                routerLogger.info("Message fits in opportunistic: \(packedPayloadSize) bytes")
            }
        }

        // Add to pending outbound queue
        pendingOutbound.append(message)
        // [TEMPORARY]
        logEnqueue(message)

        // Persist to database before processing so the message survives force-quit
        do {
            try await store(message)
        } catch {
            routerLogger.error("Failed to persist message: \(error)")
        }

        // Trigger outbound processing
        await processOutbound()
    }

    // MARK: - Inbound Message Handling

    /// Handle incoming LXMF message delivery.
    ///
    /// Unpacks message, validates signature, checks for duplicates, validates stamp if required,
    /// stores in database, updates conversation, and invokes delegate callback.
    ///
    /// - Parameters:
    ///   - data: Packed LXMF wire format
    ///   - physicalStats: Optional physical layer statistics (RSSI, SNR, Q)
    ///   - method: Delivery method actually used to receive this message
    ///     (`.opportunistic` for single-packet delivery, `.direct` for link delivery,
    ///     `.propagated` for messages pulled from a propagation node). When nil,
    ///     the value defaulted by `LXMessage.unpackFromBytes` is preserved.
    /// - Returns: True if message was accepted, false if rejected (duplicate, invalid signature, etc.)
    ///
    /// Reference: Python LXMRouter.lxmf_delivery() lines 1730-1815 (which takes a `method` kwarg
    /// and assigns `message.method = method` when provided).
    @discardableResult
    public func lxmfDelivery(
        _ data: Data,
        physicalStats: PhysicalStats? = nil,
        method: LXDeliveryMethod? = nil
    ) async -> Bool {
        await deliver(data, physicalStats: physicalStats, method: method) == .accepted
    }

    /// The full inbound pipeline with a typed outcome. `lxmfDelivery` keeps the python-shaped
    /// Bool for existing callers; `deliveryPacket` needs the outcome to decide about the proof.
    @discardableResult
    public func deliver(
        _ data: Data,
        physicalStats: PhysicalStats? = nil,
        method: LXDeliveryMethod? = nil
    ) async -> LXDeliveryOutcome {
        let dataHex = data.prefix(16).map { String(format: "%02x", $0) }.joined()
        routerLogger.info("Entry: \(data.count) bytes, prefix=\(dataHex), method=\(String(describing: method))")

        do {
            // Extract source hash to look up identity for signature validation
            // LXMF format: [dest_hash 16B][src_hash 16B][signature 64B][payload...]
            guard data.count >= 32 else {
                routerLogger.warning("REJECTED: too short (\(data.count) < 32)")
                return .rejected
            }
            let destinationHash = data.subdata(in: 0..<16)
            let sourceHash = data.subdata(in: 16..<32)
            let srcHex = sourceHash.prefix(4).map { String(format: "%02x", $0) }.joined()

            // Self-echo detection: a TCP relay broadcasts every packet
            // to all connected clients including the original sender,
            // so our own outbound LXMF messages echo back as inbound.
            // The original fix (LXMF-swift commit 9992795 "fix(lxmf):
            // prevent relay self-echo from overwriting outbound
            // messages", 2026-02-05) silenced these to keep the DB
            // record's `incoming` flag from being overwritten.
            //
            // The current narrowed form rejects only when the dest is
            // someone else (`destinationHash != localDeliveryHash`)
            // AND the method is non-propagated. Three legitimate
            // self-loop cases are intentionally allowed through:
            //
            //  1. PROPAGATION sync — we deliberately pulled this from
            //     the propagation node (`method == .propagated`).
            //  2. Self-send via DIRECT — link target is our own
            //     delivery destination; the inbound dest IS us.
            //  3. Self-send via OPPORTUNISTIC — same as #2 but single-
            //     packet. Also exercised by the iOS smoke harness
            //     (`opp_bidirectional`) and by multi-device-via-same-
            //     identity UX flows.
            //
            // The remaining rejection case — broadcast echo of an
            // outbound to someone else — is the bug case the original
            // 2026-02-05 fix targeted: source=us, destination=other,
            // method=direct/opp, packet bounced off the TCP relay back
            // into our inbound path. Those still get silenced.
            //
            // python ref: LXMF/LXMRouter.py has no self-echo gate;
            // duplicate-hash detection is the only mechanism. Documented
            // in port-deviations.md.
            let localDeliveryHash = Destination.hash(identity: identity, appName: "lxmf", aspects: ["delivery"])
            if sourceHash == localDeliveryHash
                && destinationHash != localDeliveryHash
                && method != .propagated {
                routerLogger.info("REJECTED: self-echo from \(srcHex) via \(String(describing: method))")
                return .rejected
            }

            // Look up source identity from cache for signature validation
            let sourceIdentity = identityCache[sourceHash]
            routerLogger.info("source=\(srcHex), identityCached=\(sourceIdentity != nil)")

            // Unpack message from wire format, passing source identity if known
            var message = try LXMessage.unpackFromBytes(data, sourceIdentity: sourceIdentity)
            let msgHashHex = message.hash.prefix(4).map { String(format: "%02x", $0) }.joined()
            let fieldsDesc = message.fields?.keys.map { String(format: "0x%02x", $0) }.joined(separator: ",") ?? "nil"
            routerLogger.info("Unpacked: hash=\(msgHashHex) contentLen=\(message.content.count) fields=[\(fieldsDesc)] sigValid=\(message.signatureValidated) unverified=\(String(describing: message.unverifiedReason))")

            // Override the default method (which `unpackFromBytes` always sets to `.direct`)
            // with the actual delivery method observed by the caller. This matches Python
            // LXMRouter.lxmf_delivery(): `if method: message.method = method`.
            if let method = method {
                message.method = method
            }

            // A present-but-invalid signature is always a forged or corrupt
            // message: drop it silently (Python parity).
            if message.unverifiedReason == .signatureInvalid {
                routerLogger.warning("REJECTED: invalid signature from \(srcHex)")
                return .rejected
            }

            // A message from a source whose identity we cannot recall is
            // unverifiable: its `sourceHash` is unauthenticated and could be
            // spoofed. By default we drop it BEFORE `recordDelivered`, so the
            // message hash is not blacklisted in the dedup set — once the
            // source's identity announce is recalled (`registerIdentity`) the
            // sender's retry of the same message verifies and is accepted, making
            // a `.sourceUnknown` drop transient rather than a permanent loss.
            // Persisting or delivering it would let a spoofed source forge chat
            // messages and side-effecting commands. Deviates from Python LXMF,
            // which accepts unknown-source messages as unverified; opt back in
            // with `setAcceptUnverifiedMessages(true)`. See port-deviations.md.
            if message.signatureValidated == false && !acceptUnverifiedMessages {
                routerLogger.warning("REJECTED: unverified source \(srcHex) (\(String(describing: message.unverifiedReason)))")
                return .rejected
            }

            // Host admission rule (e.g. "known contacts only"). Before dedup on purpose: a
            // rejected message is not remembered, so the same bytes are accepted once the
            // host allows the source, without the sender having to change anything.
            if let deliveryPolicy, await deliveryPolicy(sourceHash, message.fields) == false {
                routerLogger.info("REJECTED: delivery policy declined source \(srcHex) hash=\(msgHashHex)")
                return .rejectedByPolicy
            }

            // Check duplicate (transient ID = message hash)
            if hasDelivered(message.hash) {
                if ephemeralDeliveredIDs[message.hash] != nil { rememberEphemeralDelivery(message.hash) }
                routerLogger.info("REJECTED: duplicate hash=\(msgHashHex)")
                return .duplicate
            }

            // Record as delivered: cache + prune + persist so dedup survives a restart. An
            // ephemeral message's ID stays in memory only (FORK CHANGE, see port-deviations.md).
            if isEphemeral(message) {
                rememberEphemeralDelivery(message.hash)
            } else {
                recordDelivered(message.hash)
            }

            // Apply physical stats if provided
            if let stats = physicalStats {
                message.rssi = stats.rssi
                message.snr = stats.snr
                message.q = stats.q
                message.receivingInterface = stats.receivingInterface
            }

            // Mark as incoming
            message.incoming = true

            // Store in database and await completion so message is persisted
            // before the delegate callback triggers UI reload.
            do {
                try await store(message)
            } catch {
                routerLogger.error("Failed to persist message: \(error)")
                // Roll back the dedup entry. `recordDelivered` ran BEFORE the save (matching
                // python LXMRouter.py:1806, so a concurrent duplicate arriving during the save
                // `await` is still rejected) — but the save FAILED, so the message was never
                // stored. Leaving the hash blacklisted would reject the sender's retry and lose
                // the message permanently. Remove it (and re-mark dirty so the removal persists)
                // so a retry can still be accepted, and bail without firing the delegate (there
                // is nothing on disk to reload). Strictly more robust than python, which leaves
                // the entry on a failed store — see port-deviations.md.
                deliveredTransientIDs.removeValue(forKey: message.hash)
                deliveredCacheDirty = true
                return .rejected
            }

            // Invoke delegate callback on main actor
            let hasDelegate = delegateWrapper?.delegate != nil
            routerLogger.info("ACCEPTED: hash=\(msgHashHex) contentLen=\(message.content.count) fields=[\(fieldsDesc)] hasDelegate=\(hasDelegate)")
            if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
                Task { @MainActor in
                    delegate.router(self, didReceiveMessage: message)
                }
            }

            return .accepted

        } catch {
            // Invalid message format, signature failed, etc.
            // Python silently drops malformed messages
            routerLogger.error("REJECTED: unpack/validation error: \(error)")
            return .rejected
        }
    }

    // MARK: - Outbound Processing

    /// Process outbound message queue.
    ///
    /// Iterates pending messages, attempts delivery based on method and state,
    /// moves to failed queue after MAX_DELIVERY_ATTEMPTS, and schedules next processing.
    ///
    /// IMPORTANT: Actual transport delivery (send packet, establish link) deferred to Plan 06-06.
    /// For now, this prepares messages but doesn't send.
    ///
    /// Reference: Python LXMRouter.process_outbound() lines 2496-2700
    public func processOutbound() async {
        // Don't process if shutdown
        guard !isShutdown else {
            return
        }

        // Guard against reentrant calls
        guard !processingOutbound else {
            return
        }
        processingOutbound = true
        defer { processingOutbound = false }

        // [TEMPORARY]
        await wakeMessagesWithFreshPath()

        logQueueCensus()
        let passStarted = ContinuousClock.now

        // Track indices to remove (use index-based access so struct mutations persist)
        var indicesToRemove: IndexSet = []

        for i in pendingOutbound.indices {
            // Check if message already delivered
            if pendingOutbound[i].state == .delivered {
                indicesToRemove.insert(i)
                // [TEMPORARY]
                logDequeue(pendingOutbound[i], reason: "delivered")
                continue
            }

            // Check if message cancelled
            if pendingOutbound[i].state == .cancelled {
                indicesToRemove.insert(i)
                // [TEMPORARY]
                logDequeue(pendingOutbound[i], reason: "cancelled")
                notifyFailure(pendingOutbound[i], reason: .invalidStateTransition(from: .outbound, to: .cancelled))
                continue
            }

            // Check if message rejected (terminal — mirrors python
            // LXMRouter.py:2552-2556: `state == REJECTED` removes
            // from `pending_outbound` and fires the failed callback).
            // The most common source is
            // `handlePropagationSignalingPacket` setting `.rejected`
            // on an ERROR_INVALID_STAMP from the propagation node;
            // `handleOutboundResourceFailed` also sets `.rejected`
            // on a DIRECT-path resource REJECTED conclusion
            // (LXMessage.py:597). Without this guard the rejected
            // message would fall into the per-method `switch` below
            // and burn the retry budget on a known-terminal message.
            //
            // notifyFailure is intentionally NOT called here: the
            // signal handler / resource handler that set `.rejected`
            // is responsible for delegate notification (it has the
            // failure reason context — stampValidationFailed vs
            // resource REJECTED — that `processOutbound` does not).
            if pendingOutbound[i].state == .rejected {
                indicesToRemove.insert(i)
                // [TEMPORARY]
                logDequeue(pendingOutbound[i], reason: "rejected")
                continue
            }

            // Check if message has been pending too long (prevents crash loops from stuck messages)
            let messageAge = Date().timeIntervalSince1970 - pendingOutbound[i].timestamp
            if messageAge > Self.MAX_OUTBOUND_AGE {
                pendingOutbound[i].state = .failed
                let expiredMsg = pendingOutbound[i]
                indicesToRemove.insert(i)
                failedOutbound.append(expiredMsg)
                Task.detached { [database] in
                    try? await database.updateMessageState(id: expiredMsg.hash, state: .failed)
                }
                let destHex = expiredMsg.destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
                routerLogger.warning("Message expired (age=\(Int(messageAge))s): dest=\(destHex)")
                // [TEMPORARY]
                logDequeue(expiredMsg, reason: "expired(MAX_OUTBOUND_AGE)")
                notifyFailure(expiredMsg, reason: .maxAttemptsExceeded)
                continue
            }

            // Check if should attempt delivery now
            let destHex = pendingOutbound[i].destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
            let shouldAttempt = shouldAttemptDelivery(pendingOutbound[i])
            if !shouldAttempt {
                continue
            }

            // Delivery-attempt budget spent. This is NOT terminal: `MAX_OUTBOUND_AGE` (24h) is the
            // only bound on how long we keep trying, which is what that constant has always
            // claimed. Eight unproven sends means the ROUTE isn't delivering, not that the message
            // is undeliverable — the 2026-08-12 field test discarded 21 messages this way in
            // 71-87s, to a peer that was merely out of BLE range behind a stale 4-hop relay path.
            //
            // So: throw the path away so a different carrier can win it back, reset the budget for
            // that new route, and back off hard. Safe to clear the only known path because a
            // pathless queue entry now costs nothing (see `rescheduleWithoutPath`) and
            // `requestPath` re-learns it.
            if pendingOutbound[i].deliveryAttempts >= Self.MAX_DELIVERY_ATTEMPTS {
                await invalidateUnprovenPath(pendingOutbound[i].destinationHash)
                pendingOutbound[i].deliveryAttempts = 0
                // Whatever replaces this route deserves a clean slate: start its backoff at
                // RETRY_BACKOFF_BASE again rather than inheriting the dead route's history.
                pathlessBackoffSteps[pendingOutbound[i].hash] = 0
                // Back to `.outbound` so the next round actually re-sends: an opportunistic entry
                // sits at `.sent` while awaiting a proof that is never coming.
                pendingOutbound[i].state = .outbound
                pendingOutbound[i].nextDeliveryAttempt =
                    Date().addingTimeInterval(Self.UNPROVEN_ROUTE_RETRY_WAIT)
                // The park is a ceiling, not a sentence: `wakeMessagesWithFreshPath` releases it
                // the moment a usable path appears, so a peer that comes back into range is not
                // left waiting out a timer that has already been overtaken by events.
                awaitingFreshPath.insert(pendingOutbound[i].hash)
                // [TEMPORARY]
                NetworkLog.debug("[QUEUE] ROUTE-EXHAUSTED dest=\(destHex) — \(Self.MAX_DELIVERY_ATTEMPTS) "
                    + "unproven sends, path cleared, retrying in \(Int(Self.UNPROVEN_ROUTE_RETRY_WAIT))s "
                    + "(age=\(Int(Date().timeIntervalSince1970 - pendingOutbound[i].timestamp))s)")
                continue
            }

            // Increment delivery attempts
            pendingOutbound[i].deliveryAttempts += 1

            // Failover assist: a few unproven sends in a row means this ROUTE is dead, and that
            // verdict should take seconds — it is independent of how long we keep the MESSAGE.
            //
            // This used to call `markPathUnresponsive`, which keeps the entry: a transport node
            // still re-announcing the stale route simply re-asserts it, so every retry went back
            // into the same hole. Waiting for the full attempt budget instead was
            // worse — one field test measured 354s of replies fired into an `icWifi0` path belonging
            // to a LAN the peer had already left, while a working route sat unused. Clearing the
            // entry here lets the next announce win the path on merit, within ~15s.
            if pendingOutbound[i].deliveryAttempts == Self.PATH_DEMOTE_ATTEMPTS,
               await invalidateUnprovenPath(pendingOutbound[i].destinationHash) {
                // [TEMPORARY]
                NetworkLog.debug("[QUEUE] ROUTE-DEAD dest=\(destHex) — \(Self.PATH_DEMOTE_ATTEMPTS) "
                    + "unproven sends, path cleared early")
            }

            // [TEMPORARY] Time this entry's whole attempt. Registered as a `defer` so the throwing paths
            // are measured too — a delivery that fails slowly is exactly as starving to the
            // messages behind it as one that succeeds slowly.
            let attemptStarted = ContinuousClock.now
            let attemptMethod = pendingOutbound[i].method
            let attemptDestination = pendingOutbound[i].destinationHash
            defer {
                if ContinuousClock.now - attemptStarted >= Self.slowAttemptThreshold {
                    logSlowAttempt(method: attemptMethod,
                                   destination: attemptDestination,
                                   elapsed: attemptStarted,
                                   blockedBehind: dueMessagesAfter(index: i))
                }
            }

            // Attempt delivery based on method
            do {
                switch pendingOutbound[i].method {
                case .opportunistic:
                    // Opportunistic delivery: single packet via transport
                    let destHashHex = pendingOutbound[i].destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
                    routerLogger.info("Processing opportunistic to \(destHashHex), attempts=\(self.pendingOutbound[i].deliveryAttempts)")

                    // Check if we need path and don't have one
                    let hasPathForOpp = await hasPath(pendingOutbound[i].destinationHash)

                    // No path, and not one of our own delivery destinations (self-send, which
                    // resolves its key locally) → sending is IMPOSSIBLE, not merely likely to fail:
                    // `sendOpportunistic` reads the recipient's public key out of the path entry, so
                    // a "blind" attempt can only throw `.noPath`. The old gate spent
                    // MAX_PATHLESS_TRIES attempts discovering that every time. Request a path and
                    // wait WITHOUT consuming the delivery budget — see `rescheduleWithoutPath`.
                    if !hasPathForOpp, deliveryDestinations[pendingOutbound[i].destinationHash] == nil {
                        requestPath(pendingOutbound[i].destinationHash)
                        rescheduleWithoutPath(i)
                    } else {
                        // Attempt send (copy out for inout async call, then write back)
                        routerLogger.debug("Calling sendOpportunistic for \(destHashHex)")
                        var msg = pendingOutbound[i]
                        try await sendOpportunistic(&msg)
                        routerLogger.info("sendOpportunistic completed for \(destHashHex)")

                        // A delivery proof for an EARLIER send can land DURING the sendOpportunistic
                        // await and flip the queue entry to `.delivered` (handleDeliveryProofReceived).
                        // Don't clobber that terminal state with this send's `.sent` writeback — leave
                        // it for the top-of-loop `.delivered` removal.
                        guard pendingOutbound[i].state != .delivered else { break }
                        pendingOutbound[i] = msg

                        // KEEP the message in `pendingOutbound` at `.sent` and schedule the
                        // next attempt — do NOT dequeue it here. Opportunistic delivery is a
                        // single fire-and-forget packet; advancement to `.delivered` depends
                        // entirely on the returning delivery proof firing the in-memory proof
                        // callback. If that packet OR its proof is lost (lossy mesh, or — under
                        // Model B — the iOS Network Extension is suspended/jetsammed during the
                        // proof window, dropping the in-memory `pendingProofCallbacks`), the
                        // ONLY recovery is to re-send and earn a fresh proof. Mirrors python
                        // `process_outbound`, which keeps opportunistic in `pending_outbound`
                        // and re-sends every DELIVERY_RETRY_WAIT until DELIVERED or
                        // MAX_DELIVERY_ATTEMPTS (LXMRouter.py:2585-2592). The entry is removed
                        // only by the `.delivered` check at the top of this loop (set by
                        // `handleDeliveryProofReceived`) or the MAX_DELIVERY_ATTEMPTS check.
                        // (Previously it was dequeued here at `.sent`, so a single lost packet
                        // or proof stranded the message at one checkmark forever — the reported
                        // "sent messages don't always process the delivery proof" bug.)
                        // `nextDeliveryAttempt` gates the re-send (shouldAttemptDelivery) so the
                        // 1s loop can't resend-storm; the cycle-end `persistPendingState()`
                        // saves the full record (state + `deliveryAttempts`), so the retry
                        // budget survives an NE reload.
                        pendingOutbound[i].nextDeliveryAttempt = Date().addingTimeInterval(Self.DELIVERY_RETRY_WAIT)
                    }

                case .direct:
                    // Direct delivery: over link.
                    let destHashHex = pendingOutbound[i].destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()

                    // PROOF-WAIT TIMEOUT (python `__link_packet_timed_out`, LXMessage.py:613-618).
                    // A small-packet DIRECT message stays in `pendingOutbound` at `.sent` after its
                    // send (below) with `nextDeliveryAttempt = now + DELIVERY_RETRY_WAIT`. Reaching
                    // this branch means `shouldAttemptDelivery` returned true — i.e. the proof-wait
                    // window elapsed WITHOUT `handleDeliveryProofReceived` flipping it to `.delivered`.
                    // So tear down the (possibly dead) delivery link and revert to `.outbound`, then
                    // re-establish a FRESH link + re-send below. Mirrors python, whose timeout
                    // callback calls `destination.teardown()` + sets state OUTBOUND and whose
                    // `process_outbound` then pops `direct_links` and re-establishes
                    // (LXMRouter.py:2628-2670). The single `deliveryAttempts` increment at the top of
                    // this loop covers the whole revert+resend cycle. (Without this, a small-packet
                    // DIRECT message whose link proof was lost — or whose NE was suspended during the
                    // proof window — stranded at one checkmark, the same bug fixed for opportunistic.)
                    if pendingOutbound[i].state == .sent {
                        await closeAndRemoveDeliveryLink(pendingOutbound[i].destinationHash)
                        // `closeAndRemoveDeliveryLink` awaits (the actor yields its executor),
                        // so a queued `handleDeliveryProofReceived` can flip this entry to
                        // `.delivered` during the teardown. RE-CHECK before reverting — an
                        // unconditional `.outbound` here would clobber a just-delivered message
                        // back into the retry loop (it would re-send until MAX_DELIVERY_ATTEMPTS).
                        if pendingOutbound[i].state == .sent {
                            pendingOutbound[i].state = .outbound
                        }
                    }

                    // If a proof landed during the teardown above (entry now `.delivered`),
                    // skip the re-send entirely — the top-of-loop `.delivered` check removes
                    // it on the next pass. Avoids a wasted duplicate send.
                    if pendingOutbound[i].state == .delivered { break }

                    let hasPathToRecipient = await hasPath(pendingOutbound[i].destinationHash)
                    let attempt = pendingOutbound[i].deliveryAttempts
                    routerLogger.info("Direct delivery: dest=\(destHashHex), hasPath=\(hasPathToRecipient), attempt=\(attempt)")
                    if hasPathToRecipient {
                        // Attempt link-based send (copy out for inout async call)
                        routerLogger.info("Starting sendDirect to \(destHashHex)")
                        var msg = pendingOutbound[i]
                        try await sendDirect(&msg)
                        routerLogger.info("sendDirect completed to \(destHashHex)")

                        // A delivery proof for an EARLIER send can land DURING the sendDirect await
                        // and flip the queue entry to `.delivered` (handleDeliveryProofReceived). Do
                        // NOT clobber that terminal state with this send's `.sent` writeback — leave
                        // it for the top-of-loop `.delivered` removal.
                        if pendingOutbound[i].state == .delivered {
                            // proof won the race — nothing to persist or keep in queue.
                        } else {
                            pendingOutbound[i] = msg
                            let snapshot = pendingOutbound[i]
                            if snapshot.state == .sending {
                                // RESOURCE path: the large transfer is in flight; its terminal state
                                // is driven by handleResourceTransferComplete / handleOutboundResourceFailed
                                // (via pendingResourceDeliveries). Persist `.outbound` (full record) so a
                                // crash / NE restart mid-transfer re-enqueues it, and drop it from the
                                // in-memory queue (the resource callbacks own its terminal state).
                                var outboundSnapshot = snapshot
                                outboundSnapshot.state = .outbound
                                try? await store(outboundSnapshot)
                                indicesToRemove.insert(i)
                            } else {
                                // SMALL-PACKET path (state == .sent): KEEP in `pendingOutbound` and wait
                                // DELIVERY_RETRY_WAIT for the proof, mirroring the opportunistic path and
                                // python DIRECT keeping the message in `pending_outbound` until DELIVERED
                                // (LXMRouter.py:2517-2519). Re-sent over a fresh link on the next pass if
                                // still unproven (the timeout-revert at the top of this case). Full-record
                                // save so `deliveryAttempts` + state survive an NE reload (otherwise the
                                // retry budget resets to 0 → unbounded retries).
                                pendingOutbound[i].nextDeliveryAttempt = Date().addingTimeInterval(Self.DELIVERY_RETRY_WAIT)
                                try? await store(pendingOutbound[i])
                            }
                        }
                    } else {
                        // Need path first — nothing was transmitted, so don't bill the attempt.
                        routerLogger.warning("No path to \(destHashHex), requesting path")
                        requestPath(pendingOutbound[i].destinationHash)
                        rescheduleWithoutPath(i)
                    }

                case .propagated:
                    let destHashHex = pendingOutbound[i].destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()

                    guard let nodeHash = outboundPropagationNode else {
                        // Propagation node not yet configured - don't count as attempt, retry soon
                        pendingOutbound[i].deliveryAttempts -= 1  // Undo increment
                        pendingOutbound[i].nextDeliveryAttempt = Date().addingTimeInterval(3)
                        break
                    }

                    let hasPathToNode = await hasPath(nodeHash)

                    if hasPathToNode {
                        var msg = pendingOutbound[i]
                        try await sendPropagated(&msg)
                        pendingOutbound[i] = msg
                        indicesToRemove.insert(i)

                        // Mirror python LXMRouter.py:2675-2728 +
                        // LXMessage.send() (LXMessage.py:498-512):
                        // PROPAGATED+RESOURCE leaves message.state =
                        // .sending in memory until the resource-
                        // completion callback (handlePropagationAccepted
                        // / handleOutboundResourceFailed) fires when
                        // RESOURCE_PRF or a resource-conclusion is
                        // received. Persisting `.sent` unconditionally
                        // here would lie to consumers (background
                        // fetch, app re-launch) about a message whose
                        // upload may still fail — they would skip the
                        // retry and the message would be silently
                        // stuck.
                        //
                        // The small-packet branch of sendPropagated
                        // (LXMRouter+Propagation.swift:202-207) DOES
                        // await proof inline before returning and
                        // sets message.state = .sent there, so only
                        // for the resource path is the in-memory
                        // state still .sending at this point.
                        //
                        // DB-persistence policy for the resource path:
                        // we deliberately do NOT persist `.sending` to
                        // the DB. `loadPendingOutbound()` filters
                        // strictly on `state == .outbound`
                        // (LXMFDatabase.swift:459-468), so a `.sending`
                        // row is invisible to the restart queue and a
                        // crash during the in-flight window (this
                        // detached write → resource callback) would
                        // permanently strand the message.
                        //
                        // Instead we persist a full message record
                        // with state `.outbound` (safe fallback —
                        // restart-recoverable) and the CURRENT
                        // `deliveryAttempts` count. The in-flight
                        // callbacks (handlePropagationAccepted,
                        // handleOutboundResourceFailed) overwrite this
                        // with the real terminal state when they fire.
                        // Using `saveMessage` (full record) rather
                        // than `updateMessageState` (state column
                        // only) is load-bearing — without persisting
                        // `deliveryAttempts`, a resource-failure
                        // re-enqueue via `handleOutboundResourceFailed`
                        // would reload `deliveryAttempts = 0` from the
                        // DB and effectively grant unlimited retries,
                        // bypassing `MAX_DELIVERY_ATTEMPTS`.
                        // ORDERING NOTE — awaited (not detached) on
                        // purpose. The matching `.sent` write in
                        // `handlePropagationAccepted` is also awaited
                        // inside the actor, so the two are serialized
                        // by the actor's mailbox: this `.outbound`
                        // write completes before `handlePropagationAccepted`
                        // can run, so a fast RESOURCE_PRF can NEVER
                        // observe its `.sent` write being clobbered
                        // by a late-landing `.outbound` write. If
                        // either of these is changed back to
                        // `Task.detached`, the race greptile flagged
                        // (4/5 round, PR #7) returns:
                        //
                        //   T0: processOutbound detaches `.outbound`
                        //   T1: sendPropagated returns
                        //   T2: RESOURCE_PRF arrives (fast network)
                        //   T3: handlePropagationAccepted detaches `.sent`
                        //   T4: global executor runs `.sent` before
                        //       `.outbound` (no order guarantee)
                        //   T5: next launch: `.outbound` row → re-send
                        //       of an already-propagated message.
                        //
                        // The DB write is cheap (single-row UPDATE on
                        // GRDB's serial write pool) and the actor
                        // suspension during this `await` is bounded —
                        // any queued mailbox work (including
                        // `handlePropagationAccepted` triggered by an
                        // already-in-flight RESOURCE_PRF callback)
                        // simply runs after the await, preserving the
                        // observable order.
                        let snapshot = pendingOutbound[i]
                        if snapshot.state == .sending {
                            // Resource path: in-memory state is still
                            // `.sending` because RESOURCE_PRF hasn't
                            // arrived yet. Persist `.outbound` (NOT
                            // `.sending` — see policy comment above)
                            // via full-record `saveMessage` so
                            // `deliveryAttempts` is carried into the
                            // DB. `handlePropagationAccepted` (or
                            // `handleOutboundResourceFailed`) will
                            // overwrite this row when the callback
                            // fires. On crash before either callback,
                            // restart re-loads the `.outbound` row
                            // and retries.
                            var outboundSnapshot = snapshot
                            outboundSnapshot.state = .outbound
                            try? await store(outboundSnapshot)
                        } else {
                            // Small-packet path (sendPropagated set
                            // `state = .sent` after `waitForPacketProof`
                            // returned true — see
                            // LXMRouter+Propagation.swift:204-206).
                            // No callback will fire to overwrite the
                            // DB; this write IS the terminal state.
                            // Use `updateMessageState` (state column
                            // only) — `deliveryAttempts` need not be
                            // re-persisted because the message is
                            // already removed from `pendingOutbound`
                            // and there's no retry path that would
                            // re-read it.
                            //
                            // Greptile round 4 (P1) caught a bug here
                            // where the previous unconditional
                            // `saveMessage(.outbound)` clobbered the
                            // `.sent` state for small-packet successes,
                            // causing duplicate-propagation on restart.
                            try? await database.updateMessageState(id: snapshot.hash, state: snapshot.state)
                        }
                    } else {
                        // No path to the propagation node — same reasoning as the other two branches.
                        requestPath(nodeHash)
                        rescheduleWithoutPath(i)
                    }

                default:
                    // Unknown method, skip
                    break
                }
            } catch LXMFError.linkPending {
                // The link is handshaking on its own task (`watchLinkEstablishment`), which releases
                // this entry when it resolves. Nothing was sent, so the attempt isn't billed; the
                // timeout is only a backstop in case the release never comes.
                pendingOutbound[i].deliveryAttempts = max(0, pendingOutbound[i].deliveryAttempts - 1)
                pendingOutbound[i].nextDeliveryAttempt =
                    Date().addingTimeInterval(LXMFConstants.LINK_ESTABLISHMENT_TIMEOUT)
            } catch LXMFError.noPath {
                // The send never reached the wire — a path vanished between the check above and the
                // send itself (routine while a radio is going down). Identical accounting to the
                // pathless branches: request a path, reschedule, don't bill the attempt.
                requestPath(pendingOutbound[i].destinationHash)
                rescheduleWithoutPath(i)
                // [TEMPORARY] — the log only. The catch arm above is the permanent fix.
                let destHex = pendingOutbound[i].destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
                NetworkLog.debug("[QUEUE] NO-PATH dest=\(destHex) — path requested, attempt not billed "
                    + "(attempts=\(pendingOutbound[i].deliveryAttempts)/\(Self.MAX_DELIVERY_ATTEMPTS))")
            } catch {
                // Delivery failed, will retry on next cycle. Exponential rather than the old
                // linear `attempts * PATH_REQUEST_WAIT`, which took a fixed 15s to retry even a
                // one-second glitch while still reaching the cap after only a handful of tries.
                let backoffSeconds = Self.retryBackoff(step: pendingOutbound[i].deliveryAttempts - 1)
                pendingOutbound[i].nextDeliveryAttempt = Date().addingTimeInterval(backoffSeconds)
                let destHex = pendingOutbound[i].destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
                // [TEMPORARY]
                NetworkLog.debug("[QUEUE] ATTEMPT-FAIL \(pendingOutbound[i].method) dest=\(destHex) "
                    + "attempt=\(pendingOutbound[i].deliveryAttempts)/\(Self.MAX_DELIVERY_ATTEMPTS) "
                    + "backoff=\(Int(backoffSeconds))s: \(error.localizedDescription)")
                routerLogger.error("Delivery failed for \(destHex): \(error.localizedDescription), retrying in \(backoffSeconds)s")
            }
        }

        // [TEMPORARY] A pass that outruns the processing interval means the self-rescheduling loop is no
        // longer running at its nominal cadence — every message in the queue is now waiting on
        // whatever made this pass long, not on the network.
        if ContinuousClock.now - passStarted >= Self.slowAttemptThreshold {
            NetworkLog.debug("[QUEUE] pass took \(NetworkLog.ms(since: passStarted)) "
                + "(interval is \(Self.PROCESSING_INTERVAL)s) — \(queueCensus())")
        }

        // Remove sent/completed messages from pending (reverse order to preserve indices)
        for i in indicesToRemove.sorted().reversed() {
            pendingOutbound.remove(at: i)
        }

        // Drop backoff state for anything no longer queued, so the map can't outlive the queue.
        if !pathlessBackoffSteps.isEmpty {
            let live = Set(pendingOutbound.map(\.hash))
            pathlessBackoffSteps = pathlessBackoffSteps.filter { live.contains($0.key) }
        }

        // Persist state changes
        await persistPendingState()
        // Durable delivered-dedup save on the maintenance cycle (python persists
        // locally_delivered_transient_ids from its jobs/maintenance loop, LXMRouter.py:1365).
        persistDeliveredTransientIDsIfDirty()

        // Schedule next processing cycle (unless shutdown)
        if !isShutdown {
            Task {
                try? await Task.sleep(for: .seconds(Self.PROCESSING_INTERVAL))
                await processOutbound()
            }
        }
    }

    // MARK: - Utility Methods

    /// Clean expired entries from duplicate detection cache.
    ///
    /// Removes entries older than DUPLICATE_CACHE_EXPIRY (1 hour).
    private func cleanDuplicateCache() {
        let now = Date()
        let expiry = Self.DUPLICATE_CACHE_EXPIRY

        deliveredTransientIDs = deliveredTransientIDs.filter { (_, timestamp) in
            now.timeIntervalSince(timestamp) < expiry
        }
    }

    /// Load the persisted locally-delivered transient-id cache (a msgpack map of
    /// {transient_id(bin) : timestamp(float)}). Faithful port of python loading
    /// `<storagepath>/local_deliveries` (LXMRouter.py:212-216). Static so it can run from
    /// `init` before all stored properties are initialized.
    static func loadLocalDeliveries(from path: String) -> [Data: Date] {
        guard FileManager.default.fileExists(atPath: path),
              let data = try? Data(contentsOf: URL(fileURLWithPath: path)),
              let value = try? unpackLXMF(data),
              case .map(let entries) = value else {
            return [:]
        }
        var loaded: [Data: Date] = [:]
        for (key, val) in entries {
            guard case .binary(let transientID) = key else { continue }
            let ts: Double
            switch val {
            case .double(let d): ts = d
            case .float(let f): ts = Double(f)
            case .uint(let u): ts = Double(u)
            case .int(let i): ts = Double(i)
            default: continue
            }
            loaded[transientID] = Date(timeIntervalSince1970: ts)
        }
        return loaded
    }

    /// Persist the locally-delivered transient-id cache. Faithful port of python
    /// save_locally_delivered_transient_ids (LXMRouter.py:1177-1184): a msgpack map of
    /// {transient_id(bin) : timestamp(float)} written to `<db-dir>/local_deliveries`.
    func saveDeliveredTransientIDs() {
        guard let path = localDeliveriesPath else { return }
        // Snapshot on the actor (cheap dict copy), then serialize + write off the
        // actor's serial executor so the inbound hot path isn't blocked on disk I/O.
        // The serial queue keeps writes ordered, so the latest snapshot always wins
        // the atomic write. See port-deviations.md (python writes inline/synchronously,
        // LXMRouter.py:1177-1184 — an actor can't without blocking its mailbox).
        let snapshot = deliveredTransientIDs
        localDeliveriesWriteQueue.async {
            var entries: [LXMFMessagePackValue: LXMFMessagePackValue] = [:]
            for (transientID, date) in snapshot {
                entries[.binary(transientID)] = .double(date.timeIntervalSince1970)
            }
            do {
                try packLXMF(.map(entries)).write(to: URL(fileURLWithPath: path), options: .atomic)
                #if os(iOS)
                // The Network Extension writes this while the device is locked → match the
                // deliver-while-locked data-protection class.
                try? FileManager.default.setAttributes(
                    [.protectionKey: FileProtectionType.completeUntilFirstUserAuthentication],
                    ofItemAtPath: path
                )
                #endif
            } catch {
                routerLogger.warning("Failed to persist local_deliveries: \(error)")
            }
        }
    }

    /// Record a transient id (= LXMF message hash) as locally delivered: cache it, prune
    /// expired entries, and persist so the dedup survives a process restart. Mirrors python
    /// adding to locally_delivered_transient_ids + save (LXMRouter.py:1365).
    func recordDelivered(_ transientID: Data) {
        deliveredTransientIDs[transientID] = Date()
        cleanDuplicateCache()
        // In-memory only (python LXMRouter.py:1806). Durable persistence happens on the
        // periodic maintenance cycle / after a prop sync / on exit — see
        // `persistDeliveredTransientIDsIfDirty()` and `saveDeliveredTransientIDs()`.
        deliveredCacheDirty = true
    }

    /// Persist the delivered-transient-id cache if it changed since the last save.
    /// Called from the periodic processing cycle (and `notifySyncCompletion`, in the
    /// Sync extension) — the swift analogue of python saving
    /// `locally_delivered_transient_ids` from its maintenance loop (LXMRouter.py:1365),
    /// not on every delivery. Internal (not private) so the cross-file extension reaches it.
    func persistDeliveredTransientIDsIfDirty() {
        guard deliveredCacheDirty else { return }
        deliveredCacheDirty = false
        saveDeliveredTransientIDs()
    }

    /// Block until every enqueued `local_deliveries` persistence has reached disk.
    /// A barrier on the serial write queue: the hot path (`recordDelivered`) enqueues
    /// writes without blocking the actor, and this drains them at a point where
    /// durability must be guaranteed — a graceful shutdown, or a test asserting the
    /// on-disk state. (A real process restart drains the queue the same way.)
    func flushPendingLocalDeliveries() async {
        await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
            localDeliveriesWriteQueue.async { continuation.resume() }
        }
    }

    /// Notify delegate of message failure.
    ///
    /// - Parameters:
    ///   - message: Failed message
    ///   - reason: Error causing failure
    /// `internal` (was `private`) so cross-file extensions in this module
    /// can fire delegate failure callbacks. Specifically
    /// `LXMRouter+Propagation`'s ERROR_INVALID_STAMP signal handler needs
    /// to notify the delegate when the propagation node rejects a stamp.
    internal func notifyFailure(_ message: LXMessage, reason: LXMFError) {
        if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
            Task { @MainActor in
                delegate.router(self, didFailMessage: message, reason: reason)
            }
        }
    }

    /// Notify delegate of message state update.
    ///
    /// - Parameter message: Message with updated state
    public func notifyUpdate(_ message: LXMessage) {
        if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
            Task { @MainActor in
                delegate.router(self, didUpdateMessage: message)
            }
        }
    }

    // MARK: - Delivery Proof Handling

    /// Handle delivery proof received for a sent message.
    ///
    /// Updates the message state to `.delivered` in the database and notifies
    /// the delegate to trigger UI refresh (single checkmark → double checkmark).
    ///
    /// - Parameter messageHash: The LXMF message hash (32 bytes)
    public func handleDeliveryProofReceived(messageHash: Data) async {
        let hashHex = messageHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        routerLogger.error("Delivery proof received for message \(hashHex, privacy: .public)")

        // Update database state to delivered.
        //
        // ORDERING NOTE — awaited (not detached) on purpose. The
        // matching `.outbound` write in processOutbound's DIRECT
        // resource branch (LXMRouter.swift:DIRECT case) is also
        // awaited inside the actor. Because both writes run on the
        // actor's serial mailbox, the `.outbound` write always
        // completes before this function can run — so a fast
        // RESOURCE_PRF can never observe its `.delivered` write being
        // clobbered by a late-landing `.outbound` write. Mirrors the
        // same fix applied to `handlePropagationAccepted` (PR #7
        // greptile round 4).
        try? await database.updateMessageState(id: messageHash, state: .delivered)

        // Flip the in-memory `pendingOutbound` entry to `.delivered` too. Now that a sent
        // opportunistic message STAYS in the queue for retry (see processOutbound), the
        // proof handler must mark it delivered in-memory so the next processOutbound pass
        // removes it (the `.delivered` check) and STOPS re-sending — otherwise the loop
        // would keep re-sending an already-delivered message until MAX_DELIVERY_ATTEMPTS.
        // Mirrors python `__mark_delivered` setting `state = DELIVERED` in-memory
        // (LXMessage.py:558-561), which is what makes `process_outbound` drop it
        // (LXMRouter.py:2516-2519). No-op when the entry was already removed (e.g. DIRECT).
        if let idx = pendingOutbound.firstIndex(where: { $0.hash == messageHash }) {
            pendingOutbound[idx].state = .delivered
            // [TEMPORARY] End-to-end age, not time-since-last-send: for this field test the question is
            // "how long did the user wait", which spans every retry and coverage gap.
            let age = Int(Date().timeIntervalSince1970 - pendingOutbound[idx].timestamp)
            logProof(messageHash: messageHash,
                     method: "\(pendingOutbound[idx].method) age=\(age)s attempts=\(pendingOutbound[idx].deliveryAttempts)")
        } else {
            // [TEMPORARY] Already dequeued (the DIRECT/propagated resource paths remove on send), so the
            // queue can't supply age — still worth a line, since this is the delivery evidence.
            // [TEMPORARY]
            logProof(messageHash: messageHash, method: "dequeued-before-proof")
        }

        // Notify delegate for UI refresh
        if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
            let hash = messageHash
            Task { @MainActor in
                delegate.router(self, didConfirmDelivery: hash)
            }
        }
    }

    /// A DIRECT delivery link closed UNEXPECTEDLY (peer gone / network drop) while a
    /// small-packet message was in flight. The swift analog of python's `process_outbound`
    /// CLOSED branch (LXMRouter.py:2628-2647): pop the dead link and request a fresh path
    /// at once, and revert the in-flight `.sent` message to `.outbound`, so recovery doesn't
    /// wait out the full `DELIVERY_RETRY_WAIT` gate. Does NOT touch `nextDeliveryAttempt` or
    /// kick `processOutbound` — python's re-send stays `DELIVERY_RETRY_WAIT`-gated
    /// (LXMRouter.py:2647, NOT eager) and the original send already armed that gate; bumping
    /// it would regress recovery. Wired by `getOrEstablishLink`; our own deliberate teardown
    /// is suppressed because `closeAndRemoveDeliveryLink` clears the callback first.
    internal func handleLinkUnexpectedClose(destinationHash: Data, linkId: Data, reason: TeardownReason) async {
        // Identity guard: act only if THIS link is still the current delivery link for the
        // destination. A stale callback from an OLDER link (already superseded by a fresh
        // re-send over a NEWER link) must not clobber the newer in-flight send. No python
        // analog — python's single-threaded poll can't observe a stale link object.
        guard await deliveryLinks[destinationHash]?.linkId == linkId else { return }
        let destHex = destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        routerLogger.info("DIRECT link to \(destHex) closed unexpectedly (\(String(describing: reason))) — popping link + requesting path")

        // Pop the dead link (mirrors python popping `direct_links`, LXMRouter.py:2643-2644).
        await closeAndRemoveDeliveryLink(destinationHash)

        // Revert the in-flight small-packet to `.outbound` so the next processOutbound pass
        // re-sends it. The `.state == .sent` is IN the predicate (not a separate check after
        // firstIndex) for two reasons: (1) it selects the RIGHT entry when multiple messages
        // share the destination — a delivered-but-not-yet-removed one, or a second in-flight
        // send — rather than whichever is first by index; (2) evaluated AFTER the teardown
        // await, it doubles as the proof-landed re-check, so a proof that flipped the entry to
        // `.delivered` meanwhile is simply not matched (not clobbered). The filter also excludes
        // resource-path (`.sending`) messages, which own their conclusion handlers
        // (handleResourceTransferComplete / handleOutboundResourceFailed).
        if let idx = pendingOutbound.firstIndex(where: { $0.destinationHash == destinationHash && $0.state == .sent }) {
            pendingOutbound[idx].state = .outbound
            let snapshot = pendingOutbound[idx]
            try? await store(snapshot)
        }

        // Front-load the path request (mirrors python LXMRouter.py:2631) so the
        // re-establishment at the unchanged DELIVERY_RETRY_WAIT gate finds a path first-try
        // instead of burning a PATH_REQUEST_WAIT cycle.
        requestPath(destinationHash)
    }

    // MARK: - Test support
    //
    // `internal` seams (reached only via `@testable import`, never public API) so unit tests
    // can drive actor-isolated state — `deliveryLinks` / `pendingOutbound` — without standing up
    // a full link handshake. Mirrors reticulum-swift's own `_setStateForTesting` convention.

    /// Seed a delivery link for `destinationHash` (test-only).
    internal func _seedDeliveryLinkForTesting(_ link: Link, destinationHash: Data) {
        deliveryLinks[destinationHash] = link
    }

    /// Append a pre-built message to `pendingOutbound` (test-only).
    internal func _enqueuePendingForTesting(_ message: LXMessage) {
        pendingOutbound.append(message)
    }

    /// Read the in-memory state of a queued message by hash (test-only).
    internal func _pendingStateForTesting(messageHash: Data) -> LXMessageState? {
        pendingOutbound.first(where: { $0.hash == messageHash })?.state
    }

    /// Record a received ephemeral message's ID as of `date` (test-only).
    internal func _rememberEphemeralDeliveryForTesting(_ messageHash: Data, at date: Date) {
        ephemeralDeliveredIDs[messageHash] = date
    }

    internal func _ephemeralDeliveryDateForTesting(_ messageHash: Data) -> Date? {
        ephemeralDeliveredIDs[messageHash]
    }

    /// Handle outbound resource transfer completion (RESOURCE_PRF received).
    ///
    /// Called by `LXMFOutboundResourceHandler` when a resource proof is
    /// received. Looks up the corresponding message hash and routes to
    /// the right terminal-state handler based on whether the resource
    /// was a DIRECT delivery (state advances to `.delivered`) or a
    /// PROPAGATED upload (state advances to `.sent` only — propagation
    /// nodes ack the upload, not the recipient's receipt).
    ///
    /// Mirrors python `LXMessage.__as_resource` (LXMF/LXMessage.py:635-
    /// 651) which wires DIFFERENT resource callbacks per method:
    ///   - DIRECT path: `RNS.Resource(packed, destination,
    ///     callback=self.__resource_concluded, ...)` → on COMPLETE
    ///     `__mark_delivered` (LXMessage.py:556-566) → state=DELIVERED.
    ///   - PROPAGATED path: `RNS.Resource(propagation_packed, link,
    ///     callback=self.__propagation_resource_concluded, ...)` → on
    ///     COMPLETE `__mark_propagated` (LXMessage.py:568-578) →
    ///     state=SENT.
    ///
    /// Without this distinction, large PROPAGATED messages (which use
    /// Resource transfer because they exceed `LINK_PACKET_MDU` = 431
    /// bytes) incorrectly advance to DELIVERED in the iOS UI, claiming
    /// the recipient acked delivery — but the sender NEVER learns when
    /// the recipient syncs the message down from the propagation node.
    /// Tyler observed this as "PROPAGATED messages show double
    /// checkmark" on the iOS UI 2026-05-10.
    ///
    /// - Parameter resourceHash: The 32-byte resource hash
    public func handleResourceTransferComplete(resourceHash: Data) async {
        let resHex = resourceHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        guard let messageHash = pendingResourceDeliveries.removeValue(forKey: resourceHash) else {
            routerLogger.info("Resource \(resHex, privacy: .public) completed but no pending message mapping")
            return
        }
        let msgHex = messageHash.prefix(8).map { String(format: "%02x", $0) }.joined()

        // [TEMPORARY]
        NetworkLog.debug("[RES] COMPLETE res=\(resHex) → msg=\(msgHex)")

        if pendingPropagationResources.remove(resourceHash) != nil {
            // PROPAGATED resource transfer — python `__mark_propagated`.
            routerLogger.info("Resource \(resHex, privacy: .public) → message \(msgHex, privacy: .public), marking sent (propagation node ack)")
            await handlePropagationAccepted(messageHash: messageHash)
        } else {
            // DIRECT resource transfer — python `__mark_delivered`.
            routerLogger.info("Resource \(resHex, privacy: .public) → message \(msgHex, privacy: .public), marking delivered (recipient ack)")
            await handleDeliveryProofReceived(messageHash: messageHash)
        }
    }

    /// Handle outbound resource transfer FAILURE (resource concluded
    /// in any non-`.complete` state — `.failed`, `.rejected`,
    /// `.cancelled`, etc.).
    ///
    /// Mirrors python `LXMessage.__resource_concluded`
    /// (LXMF/LXMessage.py:592-601) for the DIRECT path and
    /// `__propagation_resource_concluded` (LXMessage.py:603-609) for
    /// the PROPAGATED path. Critical responsibilities:
    ///
    ///   1. Reclaim the swift-port-introduced map state
    ///      (`pendingResourceDeliveries`, `pendingPropagationResources`).
    ///      Python uses LXMessage object lifetime instead and has
    ///      nothing to clean up; we externalized the tracking so we
    ///      now have lifetime obligations python doesn't.
    ///   2. Advance message state per python's per-method semantics:
    ///      - DIRECT, resource state == .rejected → state = `.rejected`
    ///        (python `LXMessage.py:597` sets `state = REJECTED`).
    ///      - DIRECT, other non-complete (and not cancelled) →
    ///        state = `.outbound` for retry (python
    ///        `LXMessage.py:598-601` tears down the link + sets
    ///        `state = OUTBOUND`). We skip the explicit teardown
    ///        because reticulum-swift's link layer detects the
    ///        failed transfer separately; if a follow-up bug shows
    ///        the link sticks around in a bad state across retries,
    ///        re-add `await resource.link?.close(reason: .timeout)`.
    ///      - PROPAGATED, any non-complete (and not cancelled) →
    ///        state = `.outbound` (python `LXMessage.py:607-609`
    ///        does not distinguish REJECTED from other failures on
    ///        the propagation path; everything retries via the
    ///        outbound queue).
    ///
    /// Without this method, `resourceConcluded` returned early on
    /// non-complete states and the maps grew without bound across the
    /// router's lifetime; if the same resource hash were ever to
    /// re-complete (highly unlikely but not impossible), the wrong
    /// per-method state handler would fire.
    ///
    /// - Parameters:
    ///   - resourceHash: 32-byte resource hash from the failed transfer.
    ///   - resourceState: Terminal `ResourceState` reported by reticulum-swift.
    public func handleOutboundResourceFailed(
        resourceHash: Data, resourceState: ResourceState
    ) async {
        let resHex = resourceHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        let wasPropagation = pendingPropagationResources.remove(resourceHash) != nil
        guard let messageHash = pendingResourceDeliveries.removeValue(forKey: resourceHash) else {
            routerLogger.info("Outbound resource \(resHex, privacy: .public) failed (\(String(describing: resourceState))) but no pending message mapping; entries reclaimed (none found)")
            return
        }
        let msgHex = messageHash.prefix(8).map { String(format: "%02x", $0) }.joined()

        // [TEMPORARY] The image-send failure line. A resource that concludes non-complete is the most
        // likely way a picture "just doesn't arrive" while text on the same link works.
        NetworkLog.debug("[RES] FAILED res=\(resHex) → msg=\(msgHex) "
            + "state=\(resourceState) path=\(wasPropagation ? "propagated" : "direct")")

        // Drain `pendingPropagationSends` here too — the resource path
        // pushed this hash in `sendPropagated` before sendResource and
        // we kept it through the in-flight window so an
        // `ERROR_INVALID_STAMP` signal could correlate. Now that the
        // resource has terminally concluded (failure path), the FIFO
        // entry must come out so a subsequent send's hash isn't
        // mis-popped by a stray signal. Mirrors python's implicit
        // cleanup via the link's `for_lxmessage` going out of scope on
        // link teardown. Only meaningful for `wasPropagation`; DIRECT
        // resources never push into this FIFO.
        if wasPropagation {
            pendingPropagationSends.removeAll { $0 == messageHash }
        }

        // Compute the new LXMessage state per python's per-method
        // semantics. Python `LXMessage.py:592-609` guards the retry
        // path with `if self.state != CANCELLED` on BOTH the DIRECT
        // (`__resource_concluded`, line 598) and PROPAGATED
        // (`__propagation_resource_concluded`, line 607) paths —
        // meaning `.cancelled` is terminal and the message is NOT
        // re-queued for retry. The DIRECT path additionally treats
        // `RNS.Resource.REJECTED` as a distinct terminal state
        // (LXMessage.py:597). Greptile review (4/5 confidence)
        // flagged the earlier swift port for retrying on `.cancelled`,
        // which would silently burn the retry budget on a
        // peer-cancelled transfer.
        let newState: LXMessageState
        let isTerminal: Bool
        // Tracks whether the signal handler has already fired
        // `didFailMessage` for this hash (via the
        // `pendingPropagationRejections` short-circuit branch below).
        // The terminal block uses this to suppress a duplicate notify.
        var alreadyNotifiedBySignalHandler = false
        if resourceState == .cancelled {
            // Python: state stays whatever the sender already set it
            // to (typically CANCELLED if the sender cancelled, or some
            // other state if peer cancelled mid-transfer). Persist
            // `.cancelled` so the DB reflects the terminal outcome.
            newState = .cancelled
            isTerminal = true
            routerLogger.info("Outbound resource \(resHex, privacy: .public) → message \(msgHex, privacy: .public) cancelled; terminal (no retry per python LXMessage.py:598/607)")
        } else if wasPropagation && pendingPropagationRejections.contains(messageHash) {
            // Stamp-rejected PROPAGATED resource: the propagation node
            // already sent `ERROR_INVALID_STAMP` over the link's packet
            // callback, `handlePropagationSignalingPacket` has set
            // `.rejected` in the DB AND fired `didFailMessage`. The
            // resource transfer is now concluding (typically `.failed`
            // because the PN dropped the connection or the link is
            // tearing down) — without this guard we'd overwrite the
            // DB row with `.outbound` and re-enqueue for retry, which:
            //   (a) burns retry attempts on a stamp config that won't
            //       change (the PN's `outbound_propagation_node` cost
            //       is config-driven; the same stamp will be rejected
            //       again next attempt), and
            //   (b) fires repeated `didFailMessage` notifications,
            //       spamming any UI consumer that listens for delivery
            //       failures.
            //
            // Python ref: `LXMessage.py:603-609` only guards against
            // `state != CANCELLED`, so python's resource-conclusion
            // would actually clobber `REJECTED` with `OUTBOUND` —
            // but python's `pending_outbound.remove` (LXMRouter.py:
            // 2552-2556 REJECTED check) detaches the LXMessage from the
            // outbound queue before the resource callback fires, so
            // the late `state = OUTBOUND` write is a no-op on a
            // dangling object reference. Swift's port has no such
            // detachment: `handleOutboundResourceFailed` reloads the
            // message from the DB and re-appends to `pendingOutbound`
            // (see "PROPAGATED resource path re-enqueue mechanism" in
            // port-deviations.md), so the `.outbound` write actually
            // takes effect. This rejection-set check restores the
            // equivalent terminal-state semantics.
            //
            // `isTerminal = true` routes to the terminal block below,
            // but we suppress the duplicate `didFailMessage` notify
            // there (the signal handler already fired it with
            // `.stampValidationFailed`, which is the more accurate
            // reason than the resource-failure path's
            // "resource transfer rejected by peer").
            newState = .rejected
            isTerminal = true
            alreadyNotifiedBySignalHandler = true
            pendingPropagationRejections.remove(messageHash)
            routerLogger.info("Outbound PROPAGATED resource \(resHex, privacy: .public) → message \(msgHex, privacy: .public) concluded \(String(describing: resourceState)) AFTER stamp rejection; terminal (.rejected), skipping re-enqueue")
        } else if wasPropagation {
            // Python LXMessage.py:607-609: any non-complete (and not
            // cancelled, handled above) → state=OUTBOUND for retry.
            newState = .outbound
            isTerminal = false
            routerLogger.info("Outbound PROPAGATED resource \(resHex, privacy: .public) → message \(msgHex, privacy: .public) failed (\(String(describing: resourceState))); marking outbound for retry")
        } else {
            // Python LXMessage.py:596-601 (DIRECT): REJECTED is its
            // own terminal state; everything else (and not cancelled,
            // handled above) gets OUTBOUND for retry.
            if resourceState == .rejected {
                newState = .rejected
                isTerminal = true
            } else {
                newState = .outbound
                isTerminal = false
            }
            routerLogger.info("Outbound DIRECT resource \(resHex, privacy: .public) → message \(msgHex, privacy: .public) failed (\(String(describing: resourceState))); → \(String(describing: newState))")
        }

        // Persist the new state synchronously here so the in-memory
        // re-enqueue below (if applicable) can read back a consistent
        // record. Errors are non-fatal — the in-memory state on the
        // re-enqueued LXMessage is the authoritative driver for the
        // next `processOutbound` tick; DB persistence is for
        // cross-launch durability and any retry on app re-launch.
        do {
            try await database.updateMessageState(id: messageHash, state: newState)
        } catch {
            routerLogger.error("Failed to persist failed-resource state for \(msgHex, privacy: .public): \(error)")
        }

        // Re-enqueue retryable failures into `pendingOutbound`.
        //
        // Without this step, `processOutbound` had already removed the
        // message from the in-memory queue via `indicesToRemove`
        // (LXMRouter.swift:~660) BEFORE the resource conclusion
        // callback fires — there's no periodic DB→queue reload, so a
        // failed resource transfer would silently disappear from the
        // retry queue until the next app launch.
        //
        // For `.outbound`-bound retries we reload the LXMessage from
        // the DB (it has the freshly-written `.outbound` state and
        // the original packed payload), bump `deliveryAttempts` +
        // `nextDeliveryAttempt` so the next `processOutbound` tick
        // doesn't immediately re-fire and burn the retry budget, then
        // append + kick processing.
        //
        // Terminal states (`.rejected` for DIRECT, `.cancelled` for
        // either path) skip the re-enqueue — python treats both as
        // end-of-line. The DB row stays with the terminal state for
        // the UI to render (and for any background-fetch / app-
        // re-launch consumer to see).
        if isTerminal {
            // Terminal resource conclusion (`.cancelled` either path,
            // `.rejected` DIRECT-only). The message was already
            // removed from `pendingOutbound` by `processOutbound`'s
            // `indicesToRemove` after `sendDirect`/`sendPropagated`
            // returned, so `processOutbound`'s `.cancelled` /
            // `.rejected` guards never see it. The delegate's
            // `didFailMessage` would therefore never fire for these
            // cases without an explicit notify here.
            //
            // Python ref: `LXMessage.py:596-598` (DIRECT REJECTED) and
            // `LXMessage.py:598/607` (CANCELLED for either path) set
            // the terminal state AND then fire the user's failed/
            // delivery callback inline. Swift's split (callback fires
            // here, removed-from-queue elsewhere) requires the
            // explicit notify to match observable behavior.
            //
            // We reconstruct a lightweight LXMessage snapshot from
            // the DB so the delegate gets a recognizable message
            // object. If the DB lookup fails we still notify with a
            // placeholder so the delegate isn't silently starved.
            let reason: LXMFError
            switch newState {
            case .rejected:
                reason = .propagationFailed("resource transfer rejected by peer")
            case .cancelled:
                reason = .invalidStateTransition(from: .sending, to: .cancelled)
            default:
                // Defensive — only .rejected and .cancelled set
                // isTerminal=true above.
                reason = .invalidStateTransition(from: .sending, to: newState)
            }
            if alreadyNotifiedBySignalHandler {
                // `handlePropagationSignalingPacket` already fired
                // `didFailMessage` with the more accurate
                // `.stampValidationFailed` reason when the
                // ERROR_INVALID_STAMP signal arrived. The resource is
                // only concluding now (likely `.failed` from the link
                // teardown that follows a stamp rejection); firing a
                // second `didFailMessage` here would double-notify any
                // UI consumer. Skip the notify but keep the
                // terminal-state DB write above and the early return
                // below so the message stays out of the re-enqueue
                // path.
                routerLogger.debug("\(msgHex, privacy: .public) terminal (.rejected) via stamp rejection; signal handler already notified delegate")
            } else if let terminalMsg = try? await database.getMessage(id: messageHash) {
                notifyFailure(terminalMsg, reason: reason)
            } else {
                routerLogger.warning("\(msgHex, privacy: .public) terminal (\(String(describing: newState))) but DB lookup failed; delegate notify skipped")
            }
            routerLogger.debug("\(msgHex, privacy: .public) is terminal (\(String(describing: newState))); skipping re-enqueue")
            return
        }

        do {
            guard var msg = try await database.getMessage(id: messageHash) else {
                routerLogger.warning("Cannot re-enqueue \(msgHex, privacy: .public): DB lookup returned nil")
                return
            }
            // State is .outbound (already persisted above). Don't bump
            // `deliveryAttempts` here — `processOutbound` increments it
            // at line ~584 when it actually attempts delivery. Bumping
            // here too would double-count and hit MAX_DELIVERY_ATTEMPTS
            // (=8) in half the expected cycles.
            //
            // MAX_DELIVERY_ATTEMPTS budget integrity: the persisted
            // `deliveryAttempts` we just reloaded reflects the in-flight
            // attempt that just failed, because `processOutbound`'s
            // PROPAGATED+RESOURCE branch now `saveMessage`s the full
            // record (with the post-increment count) before scheduling
            // the resource transfer. Without that full-record write the
            // reload would see `deliveryAttempts = 0` and effectively
            // grant unlimited retries per resource failure. See
            // `port-deviations.md` (sub-deviation under "processOutbound
            // optimistic queue removal").
            //
            // Backoff via `nextDeliveryAttempt` ensures the re-enqueued
            // message doesn't immediately retry on the next
            // `processOutbound` tick. Mirrors python
            // `LXMRouter.py:2638/2645/2700` which schedules the next
            // attempt at `time.time() + PATH_REQUEST_WAIT` (flat — no
            // per-attempt scaling). `processOutbound`'s catch-block
            // backoff at line ~699 (which DOES scale per attempt) does
            // not fire for callback-arrived resource failures because
            // `sendPropagated` already returned successfully and the
            // failure is reported asynchronously via the resource
            // callback path — that scaling is therefore not load-
            // bearing for this code path. If persistent resource
            // failures need wider spacing in future, both this site
            // and the catch-block scaling should be re-aligned
            // together (and a unified deviation note added).
            msg.state = .outbound
            msg.nextDeliveryAttempt = Date().addingTimeInterval(Self.PATH_REQUEST_WAIT)
            pendingOutbound.append(msg)
            routerLogger.info("\(msgHex, privacy: .public) re-enqueued for retry (attempts so far: \(msg.deliveryAttempts), next attempt in \(Int(Self.PATH_REQUEST_WAIT))s)")
        } catch {
            routerLogger.error("Failed to re-enqueue \(msgHex, privacy: .public): \(error)")
            return
        }

        // Kick the processing loop so the re-enqueued message is
        // considered on the next iteration without waiting for a
        // periodic tick. Detached so we don't extend this
        // delegate-callback path's lifetime.
        Task.detached { [weak self] in
            await self?.processOutbound()
        }
    }

    /// Handle propagation-upload acceptance (RESOURCE_PRF from
    /// propagation node received, OR small-packet PROOF from
    /// propagation node received).
    ///
    /// Mirrors python `LXMessage.__mark_propagated` (LXMF/LXMessage.py
    /// :568-578) which sets `state = SENT, progress = 1.0` and fires
    /// the user's delivery callback. The user's callback is shared
    /// between direct and propagated paths in python — the SENT vs
    /// DELIVERED state distinction is what consumers (UI, etc.) read.
    ///
    /// - Parameter messageHash: The LXMF message hash (32 bytes)
    public func handlePropagationAccepted(messageHash: Data) async {
        let hashHex = messageHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        routerLogger.info("Propagation upload accepted for message \(hashHex, privacy: .public)")

        // Drain `pendingPropagationSends` so an `ERROR_INVALID_STAMP`
        // signal arriving AFTER acceptance can't pop this hash and
        // mis-attribute a later send. Mirrors python's implicit cleanup
        // via `link.for_lxmessage` going out of scope once the link
        // is torn down post-acceptance. Also clear any stale rejection
        // entry — rejection-after-acceptance is impossible per protocol
        // but the cleanup keeps the set bounded.
        pendingPropagationSends.removeAll { $0 == messageHash }
        pendingPropagationRejections.remove(messageHash)

        // Update database state to sent (NOT delivered — see comment on
        // handleResourceTransferComplete + python LXMessage.py:568-578).
        //
        // ORDERING NOTE — awaited (not detached) on purpose. The
        // matching `.outbound` write in `processOutbound`'s
        // PROPAGATED+RESOURCE branch is also awaited inside the actor.
        // Because both writes run on the actor's serial mailbox, the
        // `.outbound` write always completes before this function can
        // run — so a fast RESOURCE_PRF can never observe its `.sent`
        // write being clobbered by a late-landing `.outbound` write.
        // See the matching comment at processOutbound's
        // PROPAGATED+RESOURCE site for the full race-and-fix narrative.
        try? await database.updateMessageState(id: messageHash, state: .sent)

        // Notify delegate. We reuse `didConfirmDelivery` for the UI
        // refresh signal — the delegate's job is "this message's state
        // changed, reload it"; reading the new state is the consumer's
        // responsibility. Adding a separate `didConfirmPropagation`
        // delegate method would be a larger API change for no
        // additional information (consumers already read `.state` on
        // the reloaded message).
        if let wrapper = delegateWrapper, let delegate = wrapper.delegate {
            let hash = messageHash
            Task { @MainActor in
                delegate.router(self, didConfirmDelivery: hash)
            }
        }
    }

    // MARK: - Path Management

    /// Check if path exists for destination.
    ///
    /// - Parameter destinationHash: 16-byte destination hash
    /// - Returns: True if valid path exists
    public func hasPath(_ destinationHash: Data) async -> Bool {
        guard let pathTable = pathTable else { return false }
        return await pathTable.hasPath(for: destinationHash)
    }

    /// Request path for destination.
    ///
    /// - Parameter destinationHash: 16-byte destination hash
    public func requestPath(_ destinationHash: Data) {
        guard let transport = transport else { return }
        Task {
            await transport.requestPath(for: destinationHash)
        }
    }

    /// Persist pending message state to database.
    ///
    /// Batches all saves into a single detached Task to avoid memory accumulation
    /// from N captured message copies (important for large image messages).
    ///
    /// FORK CHANGE: saves only the messages whose stored fields changed since their last save
    /// here, and returns how many. Upstream saved every queued message on every 1 s pass, about
    /// 20 KB each time (see port-deviations.md).
    @discardableResult
    public func persistPendingState() async -> Int {
        let queued = Set(pendingOutbound.map(\.hash))
        lastSavedOutbound = lastSavedOutbound.filter { (entry: (key: Data, value: StoredOutboundState)) in
            queued.contains(entry.key)
        }
        let changed = pendingOutbound.filter { (message: LXMessage) in
            !isEphemeral(message) && lastSavedOutbound[message.hash] != StoredOutboundState(message)
        }
        guard !changed.isEmpty else { return 0 }
        for message in changed {
            lastSavedOutbound[message.hash] = StoredOutboundState(message)
        }
        Task.detached { [database] in
            for message in changed {
                try? await database.saveMessage(message)
            }
        }
        return changed.count
    }

    /// Check if delivery should be attempted for message.
    ///
    /// - Parameter message: Message to check
    /// Release messages parked by `ROUTE-EXHAUSTED` as soon as a usable path exists for them.
    ///
    /// Without this the park is a fixed `UNPROVEN_ROUTE_RETRY_WAIT`, which in the field meant a
    /// message sat on a 5-minute timer while a perfectly good route was already available — the
    /// replies that finally arrived "much later, over WebRTC and BLE" in one field test. The park
    /// exists to stop us hammering a destination we cannot reach, so it should end the instant
    /// that stops being true.
    ///
    /// Applies to anything waiting *because it had nowhere to send* — whether parked by
    /// ROUTE-EXHAUSTED or merely climbing the pathless backoff curve. Restricting it to parked
    /// messages was too narrow: in one field test a message served out ~105s of accumulated backoff
    /// after connectivity had already returned, because it had never been parked at all.
    ///
    /// Costs one path lookup per distinct stuck destination per pass — nothing when the queue is
    /// healthy, since no entry is waiting on a path.
    private func wakeMessagesWithFreshPath() async {
        func isWaitingOnAPath(_ message: LXMessage) -> Bool {
            awaitingFreshPath.contains(message.hash) || (pathlessBackoffSteps[message.hash] ?? 0) > 0
        }
        guard pendingOutbound.contains(where: isWaitingOnAPath) else { return }

        var reachable: Set<Data> = []
        var checked: Set<Data> = []
        for message in pendingOutbound where isWaitingOnAPath(message) {
            let destination = message.destinationHash
            guard checked.insert(destination).inserted else { continue }
            if await hasPath(destination) { reachable.insert(destination) }
        }

        for i in pendingOutbound.indices
        where isWaitingOnAPath(pendingOutbound[i])
            && reachable.contains(pendingOutbound[i].destinationHash) {
            let hash = pendingOutbound[i].hash
            awaitingFreshPath.remove(hash)
            // Reset the curve as well: the outage is over, so a later failure should start again
            // at RETRY_BACKOFF_BASE rather than resuming a climb that belonged to the outage.
            pathlessBackoffSteps[hash] = 0
            pendingOutbound[i].nextDeliveryAttempt = Date()
            // [TEMPORARY]
            NetworkLog.debug("[QUEUE] PATH-BACK dest=\(NetworkLog.hex8(pendingOutbound[i].destinationHash)) "
                + "— released early, path available again")
        }

        // Drop entries for messages that have since left the queue.
        let live = Set(pendingOutbound.map(\.hash))
        awaitingFreshPath = awaitingFreshPath.intersection(live)
    }

    /// Drop the current path to `destinationHash` and ask for a fresh one, after a route has
    /// absorbed a full delivery-attempt budget without ever returning a proof.
    ///
    /// `markPathUnresponsive` (the lighter `PATH_DEMOTE_ATTEMPTS` step) proved insufficient in the
    /// field: it keeps the entry, so a transport node that is still happily re-announcing a
    /// 4-hop relay route simply re-asserts it, and every retry goes back into the same hole. The
    /// peer was reachable the whole time over BLE at one hop. Removing the entry outright lets the
    /// next announce — quite possibly a nearer carrier — win the path on merit.
    /// Rate-limited per destination: clearing a path makes the next announce re-learn it, and if
    /// that announce is the same stale route we would clear it again three attempts later. In
    /// one field test that loop fired 366 times fleet-wide (260 on one device, 228 aimed at a single
    /// peer), each cycle also emitting a path request. The cooldown lets a re-learned route
    /// actually be tried before we write it off again.
    ///
    /// - Returns: true if the path was cleared, false if suppressed by the cooldown.
    /// `internal` rather than `private` so a cross-file extension can reach it — same reason
    /// `pendingOutbound` is internal. Not part of the public surface.
    @discardableResult
    func invalidateUnprovenPath(_ destinationHash: Data) async -> Bool {
        guard let pathTable else { return false }
        if let last = lastPathInvalidation[destinationHash],
           Date().timeIntervalSince(last) < Self.PATH_INVALIDATION_COOLDOWN {
            return false
        }
        lastPathInvalidation[destinationHash] = Date()
        await pathTable.remove(destinationHash: destinationHash)
        requestPath(destinationHash)
        let destHex = destinationHash.prefix(8).map { String(format: "%02x", $0) }.joined()
        routerLogger.info("Cleared unproven path to \(destHex); requested a fresh one")
        return true
    }

    /// Reschedule a queue entry that could not be attempted because no path exists, WITHOUT
    /// consuming its delivery budget.
    ///
    /// `MAX_DELIVERY_ATTEMPTS` counts *transmissions* — deliveries that were tried and failed.
    /// Billing it for "the device had no route" made the 24h `MAX_OUTBOUND_AGE` unreachable in
    /// precisely the case it exists for: a pathless message burned all 8 attempts in ~151s
    /// (4 throwing tries, then `PATH_REQUEST_WAIT` apart) and was permanently discarded. The
    /// 2026-08-12 field test lost two messages this way 66s and 82s BEFORE WiFi returned — the
    /// device recovered, the messages did not.
    ///
    /// Retries back off exponentially (see `retryBackoff`), so a two-second coverage blip is
    /// recovered in two seconds while a device that has been dark for an hour costs almost
    /// nothing. `MAX_OUTBOUND_AGE` remains the only terminal bound.
    private func rescheduleWithoutPath(_ index: Int) {
        // Undo the unconditional increment at the top of the loop. Same idiom as the
        // propagation-node-not-configured branch, which has always refunded its attempt.
        pendingOutbound[index].deliveryAttempts = max(0, pendingOutbound[index].deliveryAttempts - 1)

        let hash = pendingOutbound[index].hash
        let step = pathlessBackoffSteps[hash] ?? 0
        pathlessBackoffSteps[hash] = step + 1
        pendingOutbound[index].nextDeliveryAttempt =
            Date().addingTimeInterval(Self.retryBackoff(step: step))
    }

    /// Exponential backoff: `RETRY_BACKOFF_BASE * 2^step`, capped at `RETRY_BACKOFF_CAP`.
    /// 2s, 4s, 8s, 16s … 256s, then flat at the cap.
    ///
    /// Starting at two seconds matters as much as the cap does. Most real interruptions are
    /// brief — a lift, a doorway, a handover between carriers — and a fixed 15s floor made the
    /// recovery slower than the outage. The doubling is what keeps that cheap: a peer that is
    /// genuinely gone reaches the cap after eight tries, so it costs one attempt per five
    /// minutes rather than one every fifteen seconds.
    static func retryBackoff(step: Int) -> TimeInterval {
        let clamped = min(max(step, 0), 16)   // 2^16 already far exceeds the cap; avoids overflow
        return min(RETRY_BACKOFF_CAP, RETRY_BACKOFF_BASE * TimeInterval(1 << clamped))
    }

    /// - Returns: True if should attempt delivery now
    private func shouldAttemptDelivery(_ message: LXMessage) -> Bool {
        // Check if next attempt time has passed
        if let nextAttempt = message.nextDeliveryAttempt {
            return Date() >= nextAttempt
        }
        // If no next attempt time set, attempt now
        return true
    }
}

// MARK: - Physical Stats

/// Physical layer statistics for received messages.
///
/// Provides signal quality metrics from the physical transport layer.
public struct PhysicalStats: Sendable {
    /// Received Signal Strength Indicator (dBm)
    public var rssi: Double?

    /// Signal-to-Noise Ratio (dB)
    public var snr: Double?

    /// Link quality indicator (0.0 to 1.0)
    public var q: Double?

    /// Human-readable name of the interface that received this message
    public var receivingInterface: String?

    public init(rssi: Double? = nil, snr: Double? = nil, q: Double? = nil, receivingInterface: String? = nil) {
        self.rssi = rssi
        self.snr = snr
        self.q = q
        self.receivingInterface = receivingInterface
    }
}

// MARK: - Stored outbound state
/// The fields of a queued message's row that the router changes while it waits. `progress` is left
/// out: the row always stores 0.
private struct StoredOutboundState: Equatable {
    let state: LXMessageState
    let method: LXDeliveryMethod
    let deliveryAttempts: Int

    init(_ message: LXMessage) {
        state = message.state
        method = message.method
        deliveryAttempts = message.deliveryAttempts
    }
}
