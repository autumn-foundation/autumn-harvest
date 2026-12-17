//! Telemetry, payload codecs, payload storage, retention and activity plugins.

#[cfg(feature = "sandbox-activities")]
use std::any::TypeId;
use std::sync::Arc;

use crate::payload_codec::PayloadCodec;
use crate::retention::RetentionConfig;
use crate::telemetry::TelemetryConfig;

use super::HarvestBuilder;

impl HarvestBuilder {
    /// Install a [`TelemetryConfig`] for trace context and metrics.
    ///
    /// The worker captures trace context at enqueue and reinstates it on
    /// claim. It emits workflow, activity and timer metrics through the
    /// supplied recorder.
    ///
    /// When unset, the runtime uses safe no-op defaults — telemetry is opt-in.
    #[must_use]
    pub fn payload_codec(mut self, codec: impl PayloadCodec + 'static) -> Self {
        self.payload_codecs.set_default(Arc::new(codec));
        self
    }

    /// Register a **keyed** payload codec under `key_id` for key rotation
    /// (issue #948).
    ///
    /// [`HarvestBuilder::payload_codec`] installs one default codec. This
    /// builds a registry of codecs told apart by *key material*. During a
    /// rotation, two codecs share a `codec_id` (`"aes-gcm"`) and differ only
    /// in their key. So `codec_id` cannot tell them apart, and the stored
    /// envelope carries a `kid` instead.
    ///
    /// The **first** key registered becomes the active key (the one new writes
    /// are encoded under); rotate with
    /// [`HarvestBuilder::active_payload_codec_key`].
    ///
    /// Registering your pre-rotation codec under
    /// [`CODEC_LEGACY_KEY_ID`](crate::payload_codec::CODEC_LEGACY_KEY_ID) is
    /// what lets already-stored, `kid`-less history keep decoding.
    ///
    /// # Panics
    ///
    /// Panics when `key_id` is empty, longer than
    /// [`MAX_CODEC_KEY_ID_BYTES`](crate::payload_codec::MAX_CODEC_KEY_ID_BYTES),
    /// or contains anything outside ASCII alphanumerics and `-_.:`. A codec key
    /// id is a compile-time-constant deployment decision, not runtime input, so
    /// a malformed one is a configuration bug that must not boot.
    #[must_use]
    #[expect(clippy::expect_used, reason = "documented panic on a bad key id")]
    pub fn payload_codec_key(self, key_id: &str, codec: impl PayloadCodec + 'static) -> Self {
        self.payload_codecs
            .register_key(key_id, Arc::new(codec))
            .expect("invalid payload codec key id");
        self
    }

    /// Register an AES-256-GCM [`AeadCodec`](crate::aead_codec::AeadCodec)
    /// under its own key id (issue #1825).
    ///
    /// This is [`HarvestBuilder::payload_codec_key`] with the key id taken
    /// from the codec. The envelope `kid` and the codec header then agree.
    ///
    /// # Panics
    ///
    /// Panics when the key id is already registered. A duplicate key id is a
    /// configuration bug that must not boot.
    #[must_use]
    #[expect(clippy::expect_used, reason = "documented panic on a duplicate key id")]
    pub fn aead_payload_codec_key(self, codec: crate::aead_codec::AeadCodec) -> Self {
        codec
            .register_with(&self.payload_codecs)
            .expect("invalid AEAD payload codec key");
        self
    }

    /// Make an already-registered payload-codec key the **active** one — every
    /// new write encodes under it (issue #948).
    ///
    /// # Panics
    ///
    /// Panics when `key_id` was not registered with
    /// [`HarvestBuilder::payload_codec_key`]. Activating a key this process
    /// cannot encode with must not boot.
    #[must_use]
    #[expect(clippy::expect_used, reason = "documented panic on an unknown key id")]
    pub fn active_payload_codec_key(self, key_id: &str) -> Self {
        self.payload_codecs
            .set_active_key(key_id)
            .expect("unregistered payload codec key id");
        self
    }

    /// Encode the codec columns as well as the event payloads (issue #1979).
    ///
    /// The codec columns are the entries of `codec_rotation::CODEC_COLUMNS`
    /// (issue #1979, issue #2043). The coverage table in
    /// `docs/security-posture.md` gives a reason for each column that stays
    /// clear. The default is off.
    ///
    /// This release always decodes those columns. Turn the switch on only
    /// after every worker and every API process runs this release or later.
    /// An older reader takes an envelope for literal data. See
    /// [`PayloadCodecs::set_column_encoding`].
    #[must_use]
    pub fn encode_payload_columns(self) -> Self {
        self.payload_codecs.set_column_encoding(true);
        self
    }

    /// Register an external [`PayloadStore`](crate::payload_store::PayloadStore)
    /// for large-payload offloading via claim-check (issue #524).
    ///
    /// A payload-bearing field larger than
    /// [`payload_offload_threshold`](HarvestBuilder::payload_offload_threshold)
    /// goes to the store. A small reference envelope replaces it inline. So big
    /// blobs flow between steps without bloating `harvest_events` or tripping
    /// the #252 size cap. With no store registered, behaviour is unchanged.
    #[must_use]
    pub fn payload_store(mut self, store: impl crate::payload_store::PayloadStore) -> Self {
        self.payload_store = Some(Arc::new(store));
        self
    }

    /// Set the byte threshold above which payload-bearing fields are offloaded
    /// to the registered [`PayloadStore`](crate::payload_store::PayloadStore)
    /// (issue #524). Fields at or below the threshold stay inline. Default:
    /// [`DEFAULT_PAYLOAD_OFFLOAD_THRESHOLD`] (256 KiB). No effect without a store.
    #[must_use]
    pub const fn payload_offload_threshold(mut self, bytes: u64) -> Self {
        self.payload_offload_threshold = bytes;
        self
    }

    #[must_use]
    pub fn telemetry(mut self, telemetry: TelemetryConfig) -> Self {
        self.telemetry = Some(telemetry);
        self
    }

    /// Configure retention janitor behavior for completed workflow history.
    #[must_use]
    pub fn retention(mut self, retention: RetentionConfig) -> Self {
        self.retention = retention;
        self
    }

    /// Register a pre-retention history archiver hook.
    #[must_use]
    pub fn history_archiver(mut self, archiver: impl crate::retention::HistoryArchiver) -> Self {
        self.history_archiver = Some(Arc::new(archiver));
        self
    }

    /// The history archiver of the builder, or `None` when none is set.
    ///
    /// Pre-build counterpart of [`BuiltHarvest::history_archiver`]. A backend
    /// that never calls `build` reads the archiver here.
    ///
    /// [`BuiltHarvest::history_archiver`]: crate::builder::BuiltHarvest::history_archiver
    #[must_use]
    pub fn configured_history_archiver(
        &self,
    ) -> Option<Arc<dyn crate::retention::HistoryArchiver>> {
        self.history_archiver.clone()
    }

    /// Register a partition archiver (issue #2009).
    ///
    /// The retention sweep then exports each aged `harvest_events` partition,
    /// reads it back, and checks it before the drop. It applies only on a
    /// partitioned shard. `try_build` refuses it together with
    /// `straggler_grace_secs`, because a straggler delete removes rows that
    /// no export holds.
    #[must_use]
    pub fn partition_archiver(
        mut self,
        archiver: impl crate::partition_archive::PartitionArchiver,
    ) -> Self {
        self.partition_archiver = Some(Arc::new(archiver));
        self
    }

    /// Register an activity execution interceptor (issue #680).
    ///
    /// Interceptors wrap **every** activity execution on the worker, regular
    /// and local. Call this repeatedly to build an ordered chain. The
    /// **first-registered interceptor is the OUTERMOST wrapper**. It runs first
    /// on the way in and last on the way out. The activity handler is innermost.
    ///
    /// An interceptor may transform the input, transform the result or error,
    /// or short-circuit (returning without calling `next.run`, so the handler
    /// never runs). An interceptor error and panic are contained on the same
    /// retry / circuit-breaker / dead-letter path as a handler error/panic. See
    /// [`crate::interceptor`] for the full contract.
    #[must_use]
    pub fn activity_interceptor(
        mut self,
        interceptor: impl crate::interceptor::ActivityInterceptor,
    ) -> Self {
        self.activity_interceptors.push(Arc::new(interceptor));
        self
    }

    /// Register a sandboxed WebAssembly activity (issue #965).
    ///
    /// The activity is a normal (non-local) `ActivityInfo`. Its module bytes
    /// go to each worker's shard database at startup. The worker's WASM
    /// dispatch seam runs its guest instead of a native handler. Capabilities
    /// are deny-all by default. Grant them, and override the resource limits,
    /// queue, retry policy, or start-to-close, through the
    /// [`WasmActivityRegistration`](crate::wasm_store::WasmActivityRegistration)
    /// fluent setters.
    ///
    /// The shared WASM engine + compiled-module cache is created lazily on the
    /// first call and reused across every registered WASM activity.
    #[cfg(feature = "wasm-activities")]
    #[must_use]
    pub fn wasm_activity(
        mut self,
        registration: crate::wasm_store::WasmActivityRegistration,
    ) -> Self {
        // Leak the name/queue to `'static` for the placeholder `ActivityInfo`
        // (mirrors the MCP-tool route-generation precedent). A builder is a
        // one-time process-startup object, so a bounded leak per registered
        // activity is acceptable.
        let name: &'static str = Box::leak(registration.name.clone().into_boxed_str());
        let queue: Option<&'static str> = registration
            .queue
            .as_ref()
            .map(|q| &*Box::leak(q.clone().into_boxed_str()));
        self.activities.push(crate::info::ActivityInfo::wasm(
            name,
            queue,
            Some(registration.retry.clone()),
            registration.start_to_close,
            registration.schedule_to_close,
        ));
        self.wasm_bindings
            .insert(registration.name.clone(), registration.binding());
        if self.wasm_store.is_none() {
            self.wasm_store = Some(Arc::new(crate::wasm_activities::WasmModuleStore::new()));
        }
        // The binding (`wasm_bindings.insert`) and the `ActivityInfo` registry
        // use the LATER definition on a duplicate name (issue #965). The byte
        // blobs must match that. A blind append would keep the STALE first
        // blob's bytes. `seed_registered_wasm_modules` activates the first
        // same-name row when none is active. On a clean shard it would activate
        // the stale bytes under the newer binding, retry and queue metadata.
        // Replace-on-insert keeps exactly one entry per name, the last one.
        if let Some(existing) = self
            .wasm_module_registrations
            .iter_mut()
            .find(|(existing_name, _, _)| *existing_name == registration.name)
        {
            existing.1 = registration.wasm_bytes;
            existing.2 = registration.signature;
        } else {
            self.wasm_module_registrations.push((
                registration.name,
                registration.wasm_bytes,
                registration.signature,
            ));
        }
        self
    }

    /// Register a sandboxed code activity.
    ///
    /// The builder adds a normal activity and puts its runtime in the
    /// [`SandboxActivities`](crate::sandbox::SandboxActivities) state. One
    /// shared handler runs each request on the runtime of its activity name.
    /// See [`crate::sandbox`].
    #[cfg(feature = "sandbox-activities")]
    #[must_use]
    pub fn sandbox_activity(mut self, activity: crate::sandbox::SandboxActivity) -> Self {
        // A later sandbox registration of the same name replaces the earlier
        // one. Another kind of activity with the name stays, as for the
        // other registrations: the worker keeps the later one.
        self.activities
            .retain(|info| info.module != "sandbox" || info.name != activity.name);
        self.activities.push(activity.activity_info());
        let registry = self
            .state
            .entry(TypeId::of::<crate::sandbox::SandboxActivities>())
            .or_insert_with(|| Box::new(crate::sandbox::SandboxActivities::default()));
        if let Some(registry) = registry.downcast_mut::<crate::sandbox::SandboxActivities>() {
            registry.insert(activity);
        }
        self
    }

    /// Trust WASM modules signed by this Ed25519 public key (issue #1838).
    ///
    /// Call it once per key. With one or more keys, every registered WASM
    /// module needs a signature from a trusted key, or
    /// [`try_build`](Self::try_build) fails. The worker also checks the
    /// signature of each module before it runs it. See
    /// [`crate::wasm_signing`].
    ///
    /// The policy covers WASM activity modules on the store this builder
    /// creates. A `HandlerRegistry` built by hand needs
    /// `WasmModuleStore::set_trust_policy` instead. Hot-swap workflow modules
    /// keep their own HMAC check.
    #[cfg(feature = "wasm-activities")]
    #[must_use]
    pub fn wasm_trusted_publisher_key(mut self, public_key: [u8; 32]) -> Self {
        self.wasm_trust.ed25519_keys.push(public_key);
        self
    }

    /// Trust WASM modules signed by this raw 2592-byte ML-DSA-87 public key
    /// (issue #2867).
    ///
    /// Call it once per key. It works like
    /// [`wasm_trusted_publisher_key`](Self::wasm_trusted_publisher_key). A
    /// key of the wrong length, or one the backend refuses, fails
    /// [`try_build`](Self::try_build).
    #[cfg(feature = "wasm-activities")]
    #[must_use]
    pub fn wasm_trusted_ml_dsa_publisher_key(mut self, public_key: impl Into<Vec<u8>>) -> Self {
        self.wasm_trust.ml_dsa_keys.push(public_key.into());
        self
    }

    /// Set the WASM signature schemes that the worker accepts (issue
    /// #2867).
    ///
    /// The default accepts every scheme, Ed25519 included.
    /// [`SignatureRequirement::MlDsa`](crate::wasm_signing::SignatureRequirement::MlDsa)
    /// refuses an Ed25519-only module.
    /// [`SignatureRequirement::Composite`](crate::wasm_signing::SignatureRequirement::Composite)
    /// accepts only a module that both algorithms signed. A requirement
    /// without a trusted key of each of its algorithms fails
    /// [`try_build`](Self::try_build).
    #[cfg(feature = "wasm-activities")]
    #[must_use]
    pub const fn wasm_signature_requirement(
        mut self,
        requirement: crate::wasm_signing::SignatureRequirement,
    ) -> Self {
        self.wasm_trust.requirement = requirement;
        self
    }
}
