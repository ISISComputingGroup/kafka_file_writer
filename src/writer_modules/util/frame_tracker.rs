/// Shared frame-forming utilities.
///
/// This helper exists so that all writer modules which need the concept of a "frame" of neutron
/// data agree on the frames that form part of the run, including the order in which they were
/// received (which may otherwise be tricky, as messages from different frames can be interleaved
/// in a multi-partition Kafka stream).
///
/// It additionally rejects frames which are outside the boundaries of the run, and contains
/// shared logic for dealing with veto flags, and therefore categorising a frame as "good" or "raw".
use crate::stream::traits::KafkaMessageMeta;
use crate::writer_module::WriterModuleError;
use ahash::HashMap;
use isis_streaming_data_types::flatbuffers_generated::events_ev44::Event44Message;
use isis_streaming_data_types::flatbuffers_generated::pulse_metadata_pu00::Pu00Message;
use isis_streaming_data_types::flatbuffers_generated::veto_configuration_vc00::Vetoes;
use itertools::Itertools;
use std::time::Duration;

#[derive(Debug)]
pub struct PartialFrame {
    reference_time: Duration,
    veto_flags: Option<u32>,
    proton_charge: Option<f32>,
    period_number: Option<u32>,
    event_ids: Vec<i32>,
    event_time_offsets: Vec<i32>,
}

impl PartialFrame {
    pub fn events_len(&self) -> usize {
        self.event_time_offsets.len()
    }

    pub fn event_ids(&self) -> &[i32] {
        &self.event_ids
    }

    pub fn event_time_offsets(&self) -> &[i32] {
        &self.event_time_offsets
    }

    pub fn reference_time(&self) -> Duration {
        self.reference_time
    }
}

#[derive(Debug)]
pub struct RunFrameTracker {
    partial_frames: HashMap<(String, i32), PartialFrame>,
    enabled_vetoes: u32,
    run_start_time: Duration,
    run_stop_time: Option<Duration>,
}

impl RunFrameTracker {
    pub fn new(
        run_start_time: Duration,
        run_stop_time: Option<Duration>,
        initial_enabled_vetoes: u32,
    ) -> Self {
        RunFrameTracker {
            partial_frames: HashMap::default(),
            run_start_time,
            run_stop_time,
            enabled_vetoes: initial_enabled_vetoes,
        }
    }

    pub fn run_start_time(&self) -> Duration {
        self.run_start_time
    }

    pub fn set_stop_time(&mut self, stop_time: Duration) {
        self.run_stop_time = Some(stop_time);
    }

    /// This returns a completed ``PartialFrame``, if one has just been completed.
    pub fn on_pu00(
        &mut self,
        meta: &KafkaMessageMeta,
        pu00: &Pu00Message,
    ) -> Result<Option<PartialFrame>, WriterModuleError> {
        let reference_time =
            Duration::from_nanos(pu00.reference_time().try_into().map_err(|_| {
                WriterModuleError::InvalidData("reference time cannot be negative".to_owned())
            })?);

        if reference_time < self.run_start_time
            || reference_time > self.run_stop_time.unwrap_or(Duration::MAX)
        {
            // Do nothing with frames that fall outside run, except finalise any previous frames
            // on this topic/partition.
            return Ok(self
                .partial_frames
                .remove(&(meta.topic.to_owned(), meta.partition)));
        }

        let new_partial_frame = PartialFrame {
            reference_time,
            period_number: pu00.period_number(),
            veto_flags: pu00.vetos(),
            proton_charge: pu00.proton_charge(),
            event_ids: vec![],
            event_time_offsets: vec![],
        };

        Ok(self
            .partial_frames
            .insert((meta.topic.to_owned(), meta.partition), new_partial_frame))
    }

    pub fn on_ev44(
        &mut self,
        meta: &KafkaMessageMeta,
        ev44: &Event44Message,
    ) -> Result<(), WriterModuleError> {
        if ev44.reference_time().len() != 1 {
            return Err(WriterModuleError::InvalidData(
                "only one reference time supported in ev44".to_owned(),
            ));
        }

        let reference_time =
            Duration::from_nanos(ev44.reference_time().get(0).try_into().map_err(|_| {
                WriterModuleError::InvalidData("reference time cannot be negative".to_owned())
            })?);

        if reference_time < self.run_start_time
            || reference_time > self.run_stop_time.unwrap_or(Duration::MAX)
        {
            // Do nothing with frames that fall outside run
            return Ok(());
        }

        if let Some(partial_frame) = self
            .partial_frames
            .get_mut(&(meta.topic.to_owned(), meta.partition))
        {
            if reference_time != partial_frame.reference_time {
                return Err(WriterModuleError::InvalidData(
                    "ev44 reference time differs from metadata reference time".to_owned(),
                ));
            }

            let pixel_ids = ev44.pixel_id().ok_or_else(|| {
                WriterModuleError::InvalidData("pixel_id must be present on ev44".to_owned())
            })?;
            let time_of_flights = ev44.time_of_flight().ok_or_else(|| {
                WriterModuleError::InvalidData("time_of_flight must be present on ev44".to_owned())
            })?;

            if pixel_ids.len() != time_of_flights.len() {
                return Err(WriterModuleError::InvalidData(
                    "pixel_id and time_of_flight lengths are different".to_owned(),
                ));
            }

            partial_frame.event_ids.extend(pixel_ids);
            partial_frame.event_time_offsets.extend(time_of_flights);
        } else {
            return Err(WriterModuleError::InvalidData(
                "Missing partial frame for event data".to_owned(),
            ));
        }
        Ok(())
    }

    pub fn on_vc00(
        &mut self,
        _: &KafkaMessageMeta,
        vc00: &Vetoes,
    ) -> Result<(), WriterModuleError> {
        self.enabled_vetoes = vc00.vetoes();
        Ok(())
    }

    /// Clear and return any cached partial frames.
    ///
    /// This is intended to be called at end-of-run.
    ///
    /// The remaining partial frames are emitted in reference-time order so that
    /// different consumers see frames in the same order, regardless of hashmap ordering.
    pub fn clear(&mut self) -> Vec<PartialFrame> {
        self.partial_frames
            .drain()
            .map(|(_, v)| v)
            .sorted_unstable_by_key(|frame| frame.reference_time)
            .collect()
    }
}
