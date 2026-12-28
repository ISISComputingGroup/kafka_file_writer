//! Writer-module for the datasets making up an `NXdata` group.
//!
//! This is the main writer module for histogram-mode neutron data.
//!
//! This module adds the following datasets to its parent group:
//! - `counts`
//! - `period_index`
//! - `spectrum_index`
//! - `time_of_flight`
use crate::hdf::attr::{add_simple_string_attribute, add_typed_scalar_attribute};
use crate::hdf::dataset::AppendableDataset1D;
use crate::hdf::traits::Hdf5ErrorContext;
use crate::run_writer::run_start_parameters::RunStartParameters;
use crate::stream::traits::KafkaMessageMeta;
use crate::subscription::{Subscription, SubscriptionKey};
use crate::writer_module::{
    WriterModule, WriterModuleCreateResult, WriterModuleCreationError,
    WriterModuleCreationErrorContext, WriterModuleError, WriterModuleSpec,
};
use crate::writer_modules::util::frames::{is_vetoed, is_within_run};
use ahash::HashMap;
use hdf5::{Dataset, SimpleExtents};
use isis_streaming_data_types::DeserializedMessage;
use isis_streaming_data_types::flatbuffers_generated::run_stop_6s4t::RunStop;
use log::debug;
use ndarray::Array3;
use serde::Deserialize;
use std::time::Duration;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NXdataConfig {
    /// The Kafka topic on which to listen for incoming event data,
    /// for example `inst_events`.
    pub topic: String,

    /// The Kafka topic on which to listen for veto configuration
    /// messages, for example `inst_vetoConfig`.
    pub veto_config_topic: String,

    /// Initially-enabled vetoes. These may be overridden later by a
    /// message on the `veto_config_topic`.
    pub initial_enabled_vetoes: u32,

    /// The GZIP compression level to use for histogram datasets (1-9).
    /// If not specified or null, defaults to no compression.
    #[serde(default)]
    pub compression_level: Option<u8>,

    /// The minimum spectrum number to include in histograms (inclusive).
    /// This must be less than or equal to `max_spectrum_inclusive`.
    pub min_spectrum_inclusive: SpectrumIndexType,

    /// The maximum spectrum number to include in histograms (inclusive).
    /// This must be greater than or equal to `min_spectrum_inclusive`.
    pub max_spectrum_inclusive: SpectrumIndexType,

    /// Time channel bin-edges, as integer nanoseconds. It must:
    /// - Have at least one bin (two boundaries)
    /// - Be sorted in increasing order
    pub time_channel_boundaries_ns: Vec<i32>,
}

type CountsType = i32;
type PeriodIndexType = i32;
type SpectrumIndexType = i32;
type TimeOfFlightType = f32;

#[derive(Debug)]
pub struct NXdata {
    run_start_time_since_epoch: Duration,
    run_stop_time_since_epoch: Option<Duration>,
    data: Array3<CountsType>,
    counts_dataset: Dataset,
    enabled_vetoes: u32,
    is_frame_vetoed: HashMap<(String, i32), bool>,
    current_period: HashMap<(String, i32), u32>,
    config: NXdataConfig,
}

impl NXdata {
    fn is_within_run(&self, t: Duration) -> bool {
        is_within_run(
            t,
            self.run_start_time_since_epoch,
            self.run_stop_time_since_epoch,
        )
    }
}

impl NXdata {
    /// Accumulates events into a histogram, assuming events are already sorted
    /// in time-of-flight. The result is meaningless if events are not sorted.
    ///
    /// This is algorithmically similar to
    /// https://github.com/mantidproject/mantid/blob/0d4de52da17df6d055e285902e87ebc53d2de7f6/Framework/DataObjects/src/EventList.cpp#L2575
    /// and makes use of the fact that event-lists in ev44s are,
    /// in practice, emitted ordered in ToF if event_aggregator is configured to do so.
    /// This implementation is therefore more efficient than a binary search on bin
    /// boundaries for each event.
    fn accumulate_sorted_events(
        &mut self,
        period: usize,
        event_tofs: impl Iterator<Item = i32>,
        pixel_ids: impl Iterator<Item = i32>,
    ) {
        let mut bin_idx = 0;

        for (tof, pixel) in event_tofs.zip(pixel_ids) {
            while self
                .config
                .time_channel_boundaries_ns
                .get(bin_idx)
                .map(|&boundary| tof >= boundary)
                .unwrap_or(false)
            {
                bin_idx += 1;
            }
            if bin_idx >= self.config.time_channel_boundaries_ns.len() {
                // Since events are sorted in ToF, no more events can possibly be added to histogram.
                break;
            }
            if bin_idx >= 1
                && let Ok(pixel_idx) = (pixel - self.config.min_spectrum_inclusive).try_into()
                && let Some(elem) = self.data.get_mut((period, pixel_idx, bin_idx - 1))
            {
                *elem += 1;
            }
        }
    }

    /// Accumulates unsorted events into a histogram.
    ///
    /// As above, this is algorithmically similar to
    /// https://github.com/mantidproject/mantid/blob/0d4de52da17df6d055e285902e87ebc53d2de7f6/Framework/DataObjects/src/EventList.cpp#L2575
    ///
    /// Sorting events by ToF is more efficient than doing a binary search on each event.
    fn accumulate_unsorted_events(
        &mut self,
        period: usize,
        event_tofs: impl Iterator<Item = i32>,
        pixel_ids: impl Iterator<Item = i32>,
    ) {
        // Vec<(tof, pixel_id)>
        let mut all_events = event_tofs.zip(pixel_ids).collect::<Vec<_>>();

        all_events.sort_unstable_by_key(|e| e.0);

        let mut bin_idx = 0;

        for (tof, pixel) in all_events {
            while self
                .config
                .time_channel_boundaries_ns
                .get(bin_idx)
                .map(|&boundary| tof >= boundary)
                .unwrap_or(false)
            {
                bin_idx += 1;
            }
            if bin_idx >= self.config.time_channel_boundaries_ns.len() {
                // Since events are sorted in ToF, no more events can possibly be added to histogram.
                break;
            }
            if bin_idx >= 1
                && let Ok(pixel_idx) = (pixel - self.config.min_spectrum_inclusive).try_into()
                && let Some(elem) = self.data.get_mut((period, pixel_idx, bin_idx - 1))
            {
                *elem += 1;
            }
        }
    }
}

impl WriterModule for NXdata {
    fn on_message(
        &mut self,
        meta: &KafkaMessageMeta,
        message: &DeserializedMessage,
    ) -> Result<(), WriterModuleError> {
        match message {
            DeserializedMessage::PulseMetadataPu00(msg) => {
                let active_vetos = msg.vetos().unwrap_or(u32::MAX);
                self.is_frame_vetoed.insert(
                    (meta.topic.to_owned(), meta.partition),
                    is_vetoed(active_vetos, self.enabled_vetoes),
                );
                self.current_period.insert(
                    (meta.topic.to_owned(), meta.partition),
                    msg.period_number().unwrap_or(0),
                );
            }
            DeserializedMessage::EventDataEv44(msg) => {
                let is_vetoed = *self
                    .is_frame_vetoed
                    .get(&(meta.topic.to_owned(), meta.partition))
                    .unwrap_or(&true);

                if is_vetoed {
                    // Nothing to do for raw frames.
                    return Ok(());
                }

                let period: usize = self
                    .current_period
                    .get(&(meta.topic.to_owned(), meta.partition))
                    .and_then(|&p| p.try_into().ok())
                    .unwrap_or(0_usize);

                if msg.reference_time().len() != 1 {
                    return Err(WriterModuleError::InvalidData(
                        "multiple reference times per message not supported".to_owned(),
                    ));
                }

                let reference_time =
                    Duration::from_nanos(msg.reference_time().get(0).try_into().map_err(|_| {
                        WriterModuleError::InvalidData("negative reference time".to_owned())
                    })?);

                if !self.is_within_run(reference_time) {
                    // Nothing to do for data outside run start/stop times.
                    return Ok(());
                }

                let pixel_ids = msg
                    .pixel_id()
                    .ok_or_else(|| WriterModuleError::InvalidData("Missing pixel_id".to_owned()))?;

                let time_of_flight = msg.time_of_flight().ok_or_else(|| {
                    WriterModuleError::InvalidData("Missing time_of_flight".to_owned())
                })?;

                let pixel_ids_len = pixel_ids.len();
                let time_of_flight_len = time_of_flight.len();

                if pixel_ids_len != time_of_flight_len {
                    return Err(WriterModuleError::InvalidData(format!(
                        "pixel_id length {} does not match time_of_flight length {}",
                        pixel_ids_len, time_of_flight_len
                    )));
                }

                if time_of_flight.iter().is_sorted() {
                    self.accumulate_sorted_events(period, time_of_flight.iter(), pixel_ids.iter())
                } else {
                    self.accumulate_unsorted_events(period, time_of_flight.iter(), pixel_ids.iter())
                }
            }
            DeserializedMessage::VetoesVc00(msg) => {
                self.enabled_vetoes = msg.vetoes();
            }
            _ => {
                debug!(
                    "nxdata writer ignored message with unrecognised schema (topic={}, partition={}, offset={})",
                    meta.topic, meta.partition, meta.offset
                )
            }
        }
        Ok(())
    }

    fn on_run_stop(
        &mut self,
        _meta: &KafkaMessageMeta,
        message: &RunStop,
    ) -> Result<(), WriterModuleError> {
        self.run_stop_time_since_epoch = Some(Duration::from_millis(message.stop_time()));
        Ok(())
    }

    fn flush(&mut self) -> Result<(), WriterModuleError> {
        self.counts_dataset
            .write(&self.data)
            .err_dataset(&self.counts_dataset)?;
        Ok(())
    }
}

impl WriterModuleSpec for NXdata {
    type Config = NXdataConfig;

    const NAME: &'static str = "NXdata";

    fn create(
        group: hdf5::Group,
        run_start_parameters: &RunStartParameters,
        config: Self::Config,
    ) -> Result<WriterModuleCreateResult<Self>, WriterModuleCreationError> {
        if config.max_spectrum_inclusive < config.min_spectrum_inclusive {
            return Err(WriterModuleCreationError::ConfigInvalid {
                description: "NXdata max_spectrum must be greater than or equal to min_spectrum"
                    .to_owned(),
            });
        }

        if config.time_channel_boundaries_ns.len() < 2 {
            return Err(WriterModuleCreationError::ConfigInvalid {
                description:
                    "NXdata time_channel_boundaries_ns must have at least one bin (two boundaries)"
                        .to_owned(),
            });
        }

        if !config.time_channel_boundaries_ns.is_sorted() {
            return Err(WriterModuleCreationError::ConfigInvalid {
                description: "NXdata time_channel_boundaries_ns must be ordered".to_owned(),
            });
        }

        let subscriptions = vec![
            Subscription::new(config.topic.to_owned(), SubscriptionKey::All),
            Subscription::new(config.veto_config_topic.to_owned(), SubscriptionKey::All),
        ];

        let num_periods: usize = run_start_parameters
            .n_periods
            .try_into()
            .invalid_config_context("number of periods invalid")?;

        let num_spectra: usize = (config.max_spectrum_inclusive - config.min_spectrum_inclusive
            + 1)
        .try_into()
        .invalid_config_context("number of spectra invalid")?;

        let num_tcb_boundaries: usize = config.time_channel_boundaries_ns.len();

        let period_index = AppendableDataset1D::<PeriodIndexType>::create_dataset(
            &group,
            "period_index",
            num_periods,
            config.compression_level,
        )?;

        period_index.overwrite_with_slice(
            &(1..=num_periods
                .try_into()
                .invalid_config_context("num_periods doesn't fit in PeriodIndexType")?)
                .collect::<Vec<_>>(),
        )?;

        let spectrum_index = AppendableDataset1D::<SpectrumIndexType>::create_dataset(
            &group,
            "spectrum_index",
            num_spectra,
            config.compression_level,
        )?;

        spectrum_index.overwrite_with_slice(
            &(config.min_spectrum_inclusive..=config.max_spectrum_inclusive).collect::<Vec<_>>(),
        )?;

        let time_of_flight = AppendableDataset1D::<TimeOfFlightType>::create_dataset(
            &group,
            "time_of_flight",
            num_tcb_boundaries,
            config.compression_level,
        )?;

        time_of_flight.overwrite_with_slice(
            &(config
                .time_channel_boundaries_ns
                .iter()
                .map(|&boundary_ns| boundary_ns as TimeOfFlightType / 1000.0)
                .collect::<Vec<_>>()),
        )?;

        add_simple_string_attribute(time_of_flight.raw_dataset(), "units", "microsecond")?;
        add_typed_scalar_attribute::<i32>(time_of_flight.raw_dataset(), "axis", 1)?;
        add_typed_scalar_attribute::<i32>(time_of_flight.raw_dataset(), "primary", 1)?;

        let data = Array3::zeros((num_periods, num_spectra, num_tcb_boundaries - 1));

        let mut counts_dataset_builder = group
            .new_dataset::<CountsType>()
            .shape(SimpleExtents::new([
                num_periods,
                num_spectra,
                num_tcb_boundaries - 1,
            ]))
            .fill_value(0);

        if let Some(compression_level) = config.compression_level {
            counts_dataset_builder = counts_dataset_builder.deflate(compression_level);
        }

        let counts_dataset = counts_dataset_builder
            .create("counts")
            .err_parent_dataset(&group, "counts")?;

        add_simple_string_attribute(
            &counts_dataset,
            "axes",
            "period_index,spectrum_index,time_of_flight",
        )?;

        add_simple_string_attribute(&counts_dataset, "units", "counts")?;
        add_typed_scalar_attribute::<i32>(&counts_dataset, "signal", 1)?;

        let module = NXdata {
            run_start_time_since_epoch: Duration::from_millis(run_start_parameters.start_time_ms),
            run_stop_time_since_epoch: run_start_parameters.stop_time_ms.map(Duration::from_millis),
            enabled_vetoes: config.initial_enabled_vetoes,
            is_frame_vetoed: HashMap::default(),
            current_period: HashMap::default(),
            counts_dataset,
            data,
            config,
        };

        Ok(WriterModuleCreateResult {
            module,
            subscriptions,
        })
    }
}

// #[cfg(test)]
// mod tests {
//     use super::*;
//     use crate::hdf::file_creator::FileCreator;
//     use crate::messages::fake::{make_ev44, make_pu00};
//     use hdf5::H5Type;
//     use hdf5::types::VarLenAscii;
//     use isis_streaming_data_types::deserialize_message;
//     use ndarray::Array1;
//
//     const GROUP: &str = "test_group";
//     const TOPIC: &str = "test_topic";
//     const VETO_CONFIG_TOPIC: &str = "test_vetoConfigTopic";
//
//     const RUN_DURATION_MS: u64 = 1_000_000;
//     const RUN_START_MS: u64 = 1793876411456;
//     const RUN_START_NS: u64 = RUN_START_MS * 1_000_000;
//     const RUN_STOP_MS: u64 = RUN_START_MS + RUN_DURATION_MS;
//     const RUN_STOP_NS: u64 = RUN_STOP_MS * 1_000_000;
//
//     fn make_basic_module(
//         start_time_ms: u64,
//         stop_time_ms: u64,
//     ) -> (hdf5::File, WriterModuleCreateResult<NXdata>) {
//         let file = FileCreator::Memory.create_file("unittest").unwrap();
//         let group = file.create_group(GROUP).unwrap();
//
//         let create_result = NXdata::create(
//             group,
//             &RunStartParameters {
//                 instrument_name: "GREATINSTRUMENT".to_string(),
//                 start_time_ms,
//                 stop_time_ms: Some(stop_time_ms),
//                 ..Default::default()
//             },
//             NXdataConfig {
//                 topic: TOPIC.to_string(),
//                 veto_config_topic: VETO_CONFIG_TOPIC.to_string(),
//                 initial_enabled_vetoes: 0xFFFF,
//                 compression_level: None,
//                 min_spectrum_inclusive: 5,
//                 max_spectrum_inclusive: 10,
//             },
//         )
//         .unwrap();
//
//         (file, create_result)
//     }
//
//     fn read_total_events(file: &hdf5::File) -> TotalCountsType {
//         file.group(GROUP)
//             .unwrap()
//             .dataset("total_counts")
//             .unwrap()
//             .read_slice_1d(0..1)
//             .unwrap()[0]
//     }
//
//     fn read_array<T: H5Type>(file: &hdf5::File, dataset_name: &str) -> Array1<T> {
//         file.group(GROUP)
//             .unwrap()
//             .dataset(dataset_name)
//             .unwrap()
//             .read_slice_1d::<T, _>(..)
//             .unwrap()
//     }
//
//     fn read_string_attr(file: &hdf5::File, dataset_name: &str, attr_name: &str) -> String {
//         file.group(GROUP)
//             .unwrap()
//             .dataset(dataset_name)
//             .unwrap()
//             .attr(attr_name)
//             .unwrap()
//             .read_scalar::<VarLenAscii>()
//             .unwrap()
//             .to_string()
//     }
//
//     fn send_messages(module: &mut NXdata, messages: impl Iterator<Item = (i32, Vec<u8>)>) {
//         for (partition, message) in messages.into_iter() {
//             module
//                 .on_message(
//                     &KafkaMessageMeta {
//                         topic: TOPIC,
//                         offset: 0,
//                         partition,
//                         key: None,
//                         timestamp: Some(0),
//                     },
//                     &deserialize_message(&message).unwrap(),
//                 )
//                 .unwrap();
//         }
//         module.flush().unwrap();
//     }
// }
