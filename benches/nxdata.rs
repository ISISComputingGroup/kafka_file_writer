/// This benchmarks writes event data to an in-memory file; it only exercises the
/// NXevent_data writer module, and it's corresponding HDF5 write path (including chunking
/// and compression, but not disk write speed).
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use isis_streaming_data_types::deserialize_message;
use kafka_file_writer::hdf::file_creator::FileCreator;
use kafka_file_writer::messages::fake::{FAKE_DATA_MAX_DET_ID, make_event_stream_messages};
use kafka_file_writer::run_writer::run_start_parameters::RunStartParameters;
use kafka_file_writer::stream::traits::KafkaMessageMeta;
use kafka_file_writer::writer_module::{WriterModule, WriterModuleSpec};
use kafka_file_writer::writer_modules::nxdata::{NXdata, NXdataConfig};
use std::hint::black_box;

fn benchmark_histogram_writing(c: &mut Criterion) {
    // Reported throughput represents histogramming events & saving them to file every ~60 seconds
    // (i.e. representative of a short, but plausible, run).
    // Note: a large fraction of the cost is fixed, writing (and optionally compressing) the
    // histogram to HDF5. Reported throughput will therefore change significantly with a different
    // number of frames.
    const NUM_FRAMES: i64 = 50 * 60;

    let one_microsecond_bins = (0..=20000).map(|n| n * 1000).collect::<Vec<_>>();

    for num_events_per_frame in [0, 10, 1000, 100_000] {
        for histogram_compression in [false, true] {
            let messages = make_event_stream_messages(NUM_FRAMES, num_events_per_frame).unwrap();
            let n_bytes = messages.iter().map(|m| m.len()).sum::<usize>();

            let mut group = c.benchmark_group("histogram_writing");
            group.sample_size(10);
            group.throughput(Throughput::ElementsAndBytes {
                elements: NUM_FRAMES as u64,
                bytes: n_bytes as u64,
            });

            group.bench_function(
                BenchmarkId::new(
                    "histogram_writing",
                    format!(
                        "{} events per frame ({})",
                        num_events_per_frame,
                        if histogram_compression {
                            "compressed"
                        } else {
                            "uncompressed"
                        }
                    ),
                ),
                |b| {
                    b.iter_batched(
                        || {
                            let file = FileCreator::Memory.create_file("benchmark").unwrap();
                            let group = file.create_group("bench").unwrap();

                            let create_result = NXdata::create(
                                group,
                                &RunStartParameters {
                                    instrument_name: "bench".to_string(),
                                    start_time_ms: 0,
                                    stop_time_ms: Some(u64::MAX),
                                    n_periods: 1,
                                    ..Default::default()
                                },
                                NXdataConfig {
                                    topic: "someTopic".to_string(),
                                    veto_config_topic: "someVetoConfigTopic".to_string(),
                                    compression_level: if histogram_compression {
                                        Some(1)
                                    } else {
                                        None
                                    },
                                    initial_enabled_vetoes: 0,
                                    min_spectrum_inclusive: 0,
                                    max_spectrum_inclusive: FAKE_DATA_MAX_DET_ID,
                                    time_channel_boundaries_ns: one_microsecond_bins.clone(),
                                },
                            )
                            .unwrap();

                            create_result.module
                        },
                        |mut module| {
                            messages.iter().for_each(|msg| {
                                let meta = KafkaMessageMeta {
                                    topic: "",
                                    timestamp: Some(1),
                                    offset: 0,
                                    partition: 0,
                                    key: None,
                                };
                                let deserialized = deserialize_message(&black_box(msg)).unwrap();
                                module.on_message(&black_box(meta), &deserialized).unwrap();
                            });
                            module.flush().unwrap();
                            module
                        },
                        BatchSize::LargeInput,
                    )
                },
            );
        }
    }
}

criterion_group! {
    benches,
    benchmark_histogram_writing
}
criterion_main!(benches);
