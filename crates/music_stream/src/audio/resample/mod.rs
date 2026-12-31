//! Sample-rate conversion and reusable resampler buffers.

mod rubato_backend {
    use std::collections::VecDeque;

    use rubato::audioadapter_buffers::direct::InterleavedSlice;
    use rubato::{
        Async, FixedAsync, Indexing, Resampler, SincInterpolationParameters, SincInterpolationType,
        WindowFunction, calculate_cutoff,
    };

    use crate::audio::AudioFormat;
    use crate::audio::decode::{DecodePoll, DecodedChunk, DecoderBackend};
    use crate::audio::dsp::{ReplayGainMetadata, to_stereo_interleaved};
    use crate::error::{MusicStreamError, Result};

    const DEFAULT_CHUNK_FRAMES: usize = 1024;
    const MAX_RECYCLED_BUFFERS: usize = 4;
    const MAX_RECYCLED_BUFFER_SAMPLES: usize = 48_000 * 2;

    #[derive(Clone, Debug)]
    pub struct RubatoResamplerConfig {
        pub target: AudioFormat,
        pub chunk_frames: usize,
        pub max_resample_ratio_relative: f64,
        pub sinc_len: usize,
        pub oversampling_factor: usize,
        pub interpolation: SincInterpolationType,
        pub window: WindowFunction,
    }

    impl RubatoResamplerConfig {
        #[must_use]
        pub fn new(target: AudioFormat) -> Self {
            Self {
                target,
                chunk_frames: DEFAULT_CHUNK_FRAMES,
                max_resample_ratio_relative: 1.1,
                sinc_len: 128,
                oversampling_factor: 256,
                interpolation: SincInterpolationType::Quadratic,
                window: WindowFunction::Blackman2,
            }
        }

        pub fn validate(&self) -> Result<()> {
            if self.target.sample_rate == 0 {
                return Err(MusicStreamError::InvalidConfig(
                    "target sample_rate must be greater than zero".to_owned(),
                ));
            }
            if self.target.channels == 0 {
                return Err(MusicStreamError::InvalidConfig(
                    "target channels must be greater than zero".to_owned(),
                ));
            }
            if self.chunk_frames == 0 {
                return Err(MusicStreamError::InvalidConfig(
                    "rubato chunk_frames must be greater than zero".to_owned(),
                ));
            }
            if self.max_resample_ratio_relative <= 1.0 {
                return Err(MusicStreamError::InvalidConfig(
                    "max_resample_ratio_relative must be greater than 1.0".to_owned(),
                ));
            }
            if self.sinc_len == 0 {
                return Err(MusicStreamError::InvalidConfig(
                    "sinc_len must be greater than zero".to_owned(),
                ));
            }
            if self.oversampling_factor == 0 {
                return Err(MusicStreamError::InvalidConfig(
                    "oversampling_factor must be greater than zero".to_owned(),
                ));
            }

            Ok(())
        }
    }

    pub struct RubatoResamplingDecoder<D> {
        inner: D,
        config: RubatoResamplerConfig,
        resampler: Option<Box<dyn Resampler<f32>>>,
        input_sample_rate: Option<u32>,
        resample_channels: Option<u16>,
        pending_input: Vec<f32>,
        pending_input_start: usize,
        pending_output: VecDeque<DecodedChunk>,
        recycled_buffers: Vec<Vec<f32>>,
        transformed: bool,
        trim_output_frames_remaining: usize,
        input_frames_seen: usize,
        output_frames_emitted: usize,
        source_ended: bool,
    }

    impl<D> std::fmt::Debug for RubatoResamplingDecoder<D>
    where
        D: std::fmt::Debug,
    {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter
                .debug_struct("RubatoResamplingDecoder")
                .field("inner", &self.inner)
                .field("config", &self.config)
                .field("input_sample_rate", &self.input_sample_rate)
                .field("resample_channels", &self.resample_channels)
                .field("pending_input_samples", &self.pending_input.len())
                .field("pending_output_chunks", &self.pending_output.len())
                .field(
                    "trim_output_frames_remaining",
                    &self.trim_output_frames_remaining,
                )
                .field("input_frames_seen", &self.input_frames_seen)
                .field("output_frames_emitted", &self.output_frames_emitted)
                .field("source_ended", &self.source_ended)
                .finish_non_exhaustive()
        }
    }

    impl<D> RubatoResamplingDecoder<D> {
        pub fn new(inner: D, config: RubatoResamplerConfig) -> Result<Self> {
            config.validate()?;
            Ok(Self {
                inner,
                config,
                resampler: None,
                input_sample_rate: None,
                resample_channels: None,
                pending_input: Vec::new(),
                pending_input_start: 0,
                pending_output: VecDeque::new(),
                recycled_buffers: Vec::new(),
                transformed: false,
                trim_output_frames_remaining: 0,
                input_frames_seen: 0,
                output_frames_emitted: 0,
                source_ended: false,
            })
        }
    }

    impl<D> DecoderBackend for RubatoResamplingDecoder<D>
    where
        D: DecoderBackend,
    {
        fn poll_decode(&mut self) -> Result<DecodePoll> {
            if let Some(chunk) = self.pending_output.pop_front() {
                return Ok(DecodePoll::Chunk(chunk));
            }
            if self.source_ended {
                return Ok(DecodePoll::End);
            }

            loop {
                match self.inner.poll_decode()? {
                    DecodePoll::Chunk(chunk) => {
                        self.accept_chunk(chunk)?;
                        if let Some(chunk) = self.pending_output.pop_front() {
                            return Ok(DecodePoll::Chunk(chunk));
                        }
                    }
                    DecodePoll::NeedMore => return Ok(DecodePoll::NeedMore),
                    DecodePoll::End => {
                        self.source_ended = true;
                        self.finish()?;
                        return Ok(self
                            .pending_output
                            .pop_front()
                            .map_or(DecodePoll::End, DecodePoll::Chunk));
                    }
                }
            }
        }

        fn recycle(&mut self, chunk: DecodedChunk) {
            if self.transformed {
                self.recycle_buffer(chunk.samples_interleaved);
            } else {
                self.inner.recycle(chunk);
            }
        }

        fn replay_gain_metadata(&self) -> Option<ReplayGainMetadata> {
            self.inner.replay_gain_metadata()
        }
    }

    impl<D> RubatoResamplingDecoder<D>
    where
        D: DecoderBackend,
    {
        fn accept_chunk(&mut self, mut chunk: DecodedChunk) -> Result<()> {
            let input_sample_rate = chunk.sample_rate;
            let channels_match = chunk.channels == self.config.target.channels;
            if channels_match && input_sample_rate == self.config.target.sample_rate {
                self.pending_output.push_back(chunk);
                return Ok(());
            }

            self.transformed = true;
            if input_sample_rate == self.config.target.sample_rate {
                let normalized = if channels_match {
                    std::mem::take(&mut chunk.samples_interleaved)
                } else {
                    if self.config.target.channels != 2 {
                        return Err(MusicStreamError::Unsupported(format!(
                            "channel normalization to {} channels is not supported",
                            self.config.target.channels
                        )));
                    }
                    let mut normalized = self.take_recycled_buffer();
                    to_stereo_interleaved(
                        &chunk.samples_interleaved,
                        chunk.channels,
                        &mut normalized,
                    )?;
                    normalized
                };
                self.inner.recycle(chunk);
                self.pending_output.push_back(DecodedChunk {
                    sample_rate: self.config.target.sample_rate,
                    channels: self.config.target.channels,
                    samples_interleaved: normalized,
                });
                return Ok(());
            }

            let resample_channels = if chunk.channels == 1 && self.config.target.channels == 2 {
                1
            } else {
                self.config.target.channels
            };
            let channels_match_resampler = chunk.channels == resample_channels;
            let mut normalized = if channels_match_resampler {
                std::mem::take(&mut chunk.samples_interleaved)
            } else {
                if self.config.target.channels != 2 {
                    return Err(MusicStreamError::Unsupported(format!(
                        "channel normalization to {} channels is not supported",
                        self.config.target.channels
                    )));
                }
                let mut normalized = self.take_recycled_buffer();
                to_stereo_interleaved(&chunk.samples_interleaved, chunk.channels, &mut normalized)?;
                normalized
            };
            let frames = normalized.len() / usize::from(resample_channels);

            self.ensure_resampler(input_sample_rate, resample_channels)?;
            self.input_frames_seen = self.input_frames_seen.saturating_add(frames);
            self.compact_pending_input();
            self.pending_input.append(&mut normalized);
            if channels_match_resampler {
                chunk.samples_interleaved = normalized;
            } else {
                self.recycle_buffer(normalized);
            }
            self.inner.recycle(chunk);
            self.process_full_chunks()
        }

        fn take_recycled_buffer(&mut self) -> Vec<f32> {
            self.recycled_buffers.pop().unwrap_or_default()
        }

        fn recycle_buffer(&mut self, mut samples: Vec<f32>) {
            samples.clear();
            if samples.capacity() <= MAX_RECYCLED_BUFFER_SAMPLES
                && self.recycled_buffers.len() < MAX_RECYCLED_BUFFERS
            {
                self.recycled_buffers.push(samples);
            }
        }

        fn ensure_resampler(
            &mut self,
            input_sample_rate: u32,
            resample_channels: u16,
        ) -> Result<()> {
            if let Some(existing) = self.input_sample_rate {
                if existing != input_sample_rate {
                    return Err(MusicStreamError::ResampleError(
                        "decoder changed sample rate mid-stream".to_owned(),
                    ));
                }
                if self.resample_channels != Some(resample_channels) {
                    return Err(MusicStreamError::ResampleError(
                        "decoder changed channel count mid-stream".to_owned(),
                    ));
                }
                return Ok(());
            }

            let ratio = f64::from(self.config.target.sample_rate) / f64::from(input_sample_rate);
            let params = SincInterpolationParameters {
                sinc_len: self.config.sinc_len,
                f_cutoff: Some(calculate_cutoff::<f32>(
                    self.config.sinc_len,
                    self.config.window,
                )),
                interpolation: self.config.interpolation,
                oversampling_factor: self.config.oversampling_factor,
                window: self.config.window,
            };
            let resampler = Async::<f32>::new_sinc(
                ratio,
                self.config.max_resample_ratio_relative,
                &params,
                self.config.chunk_frames,
                usize::from(resample_channels),
                FixedAsync::Input,
            )
            .map_err(map_rubato_construction_error)?;

            self.trim_output_frames_remaining = resampler.output_delay();
            self.input_sample_rate = Some(input_sample_rate);
            self.resample_channels = Some(resample_channels);
            self.resampler = Some(Box::new(resampler));
            Ok(())
        }

        fn process_full_chunks(&mut self) -> Result<()> {
            loop {
                let input_frames_next = self
                    .resampler
                    .as_ref()
                    .ok_or_else(|| {
                        MusicStreamError::Internal(
                            "rubato resampler was not initialized".to_owned(),
                        )
                    })?
                    .input_frames_next();
                if self.pending_input_frames() < input_frames_next {
                    return Ok(());
                }

                self.process_one(None)?;
            }
        }

        fn finish(&mut self) -> Result<()> {
            if self.resampler.is_none() {
                return Ok(());
            }

            let pending_frames = self.pending_input_frames();
            if pending_frames > 0 {
                self.process_one(Some(pending_frames))?;
            }

            let expected_output_frames = self.expected_output_frames()?;
            while self.output_frames_emitted < expected_output_frames {
                self.process_one(Some(0))?;
            }

            Ok(())
        }

        fn process_one(&mut self, partial_len: Option<usize>) -> Result<()> {
            let channels = usize::from(self.resample_channels.ok_or_else(|| {
                MusicStreamError::Internal("resampler channels were not initialized".to_owned())
            })?);
            let target_channels = usize::from(self.config.target.channels);
            let input_frames = self.pending_input_frames();
            let mut output = self.take_recycled_buffer();
            let resampler = self.resampler.as_mut().ok_or_else(|| {
                MusicStreamError::Internal("rubato resampler was not initialized".to_owned())
            })?;
            let stride = target_channels.max(channels);
            let output_frames_next = resampler.output_frames_next();
            let output_capacity = resampler.output_frames_max().max(output_frames_next) * stride;
            if output.capacity() < output_capacity {
                output.reserve_exact(output_capacity - output.len());
            }
            output.resize(output_frames_next * stride, 0.0);

            let input_adapter = InterleavedSlice::new(
                &self.pending_input[self.pending_input_start..],
                channels,
                input_frames,
            )
            .map_err(map_size_error)?;
            let mut output_adapter =
                InterleavedSlice::new_mut(&mut output, channels, output_frames_next)
                    .map_err(map_size_error)?;
            let indexing = partial_len.map(|partial_len| Indexing {
                input_offset: 0,
                output_offset: 0,
                partial_len: Some(partial_len),
                active_channels_mask: None,
            });
            let (input_used, output_written) = resampler
                .process_into_buffer(&input_adapter, &mut output_adapter, indexing.as_ref())
                .map_err(map_rubato_error)?;

            let actual_input_used = partial_len.map_or(input_used, |len| len.min(input_frames));
            let consumed = actual_input_used * channels;
            if consumed > 0 {
                self.pending_input_start = self.pending_input_start.saturating_add(consumed);
            }

            if output_written == 0 {
                self.recycle_buffer(output);
                return Ok(());
            }

            if self.trim_output_frames_remaining >= output_written {
                self.trim_output_frames_remaining -= output_written;
                self.recycle_buffer(output);
                return Ok(());
            }

            let skip_frames = self.trim_output_frames_remaining;
            self.trim_output_frames_remaining = 0;
            let mut emit_frames = output_written - skip_frames;

            if self.source_ended {
                let remaining = self
                    .expected_output_frames()?
                    .saturating_sub(self.output_frames_emitted);
                emit_frames = emit_frames.min(remaining);
            }

            if emit_frames == 0 {
                self.recycle_buffer(output);
                return Ok(());
            }

            let start = skip_frames * channels;
            let end = start + emit_frames * channels;
            if start > 0 {
                output.copy_within(start..end, 0);
            }
            if channels == target_channels {
                output.truncate(emit_frames * channels);
            } else if channels == 1 && target_channels == 2 {
                for frame in (0..emit_frames).rev() {
                    let sample = output[frame];
                    output[frame * 2] = sample;
                    output[frame * 2 + 1] = sample;
                }
                output.truncate(emit_frames * target_channels);
            } else {
                return Err(MusicStreamError::Internal(format!(
                    "unsupported post-resample channel expansion {channels} -> {target_channels}"
                )));
            }
            self.pending_output.push_back(DecodedChunk {
                sample_rate: self.config.target.sample_rate,
                channels: self.config.target.channels,
                samples_interleaved: output,
            });
            self.output_frames_emitted = self.output_frames_emitted.saturating_add(emit_frames);
            Ok(())
        }

        fn pending_input_frames(&self) -> usize {
            self.pending_input
                .len()
                .saturating_sub(self.pending_input_start)
                / usize::from(
                    self.resample_channels
                        .unwrap_or(self.config.target.channels),
                )
        }

        fn compact_pending_input(&mut self) {
            if self.pending_input_start == self.pending_input.len() {
                self.pending_input.clear();
                self.pending_input_start = 0;
            } else if self.pending_input_start >= self.pending_input.len() / 2 {
                let remaining = self.pending_input.len() - self.pending_input_start;
                self.pending_input
                    .copy_within(self.pending_input_start.., 0);
                self.pending_input.truncate(remaining);
                self.pending_input_start = 0;
            }
        }

        fn expected_output_frames(&self) -> Result<usize> {
            let input_rate = self.input_sample_rate.ok_or_else(|| {
                MusicStreamError::Internal("input sample rate was not initialized".to_owned())
            })?;
            Ok(
                (self.input_frames_seen as f64 * f64::from(self.config.target.sample_rate)
                    / f64::from(input_rate))
                .ceil() as usize,
            )
        }
    }

    fn map_rubato_error(error: rubato::ResampleError) -> MusicStreamError {
        MusicStreamError::ResampleError(error.to_string())
    }

    fn map_rubato_construction_error(
        error: rubato::ResamplerConstructionError,
    ) -> MusicStreamError {
        MusicStreamError::ResampleError(error.to_string())
    }

    fn map_size_error(error: rubato::audioadapter_buffers::SizeError) -> MusicStreamError {
        MusicStreamError::ResampleError(error.to_string())
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::audio::decode::MemoryDecoder;

        #[test]
        fn resampling_decoder_converts_44100_mono_to_48000_stereo() {
            let frames = 4_410;
            let source = DecodedChunk {
                sample_rate: 44_100,
                channels: 1,
                samples_interleaved: (0..frames)
                    .map(|index| ((index as f32) / 32.0).sin() * 0.5)
                    .collect(),
            };
            let mut decoder = RubatoResamplingDecoder::new(
                MemoryDecoder::new([source]),
                RubatoResamplerConfig::new(AudioFormat {
                    sample_rate: 48_000,
                    channels: 2,
                }),
            )
            .expect("resampling decoder");

            let mut output_frames = 0;
            loop {
                match decoder.poll_decode().expect("decode") {
                    DecodePoll::Chunk(chunk) => {
                        assert_eq!(chunk.sample_rate, 48_000);
                        assert_eq!(chunk.channels, 2);
                        assert_eq!(chunk.samples_interleaved.len() % 2, 0);
                        assert!(
                            chunk
                                .samples_interleaved
                                .as_chunks::<2>()
                                .0
                                .iter()
                                .all(|frame| frame[0] == frame[1])
                        );
                        output_frames += chunk.samples_per_channel();
                    }
                    DecodePoll::NeedMore => panic!("memory decoder should not need more data"),
                    DecodePoll::End => break,
                }
            }

            assert_eq!(output_frames, 4_800);
        }

        #[test]
        fn mono_first_resampling_matches_duplicate_stereo_input() {
            let mono: Vec<f32> = (0..4_410)
                .map(|index| ((index as f32) / 32.0).sin() * 0.5)
                .collect();
            let stereo: Vec<f32> = mono.iter().flat_map(|sample| [*sample, *sample]).collect();
            let drain = |channels, samples| {
                let source = DecodedChunk {
                    sample_rate: 44_100,
                    channels,
                    samples_interleaved: samples,
                };
                let mut decoder = RubatoResamplingDecoder::new(
                    MemoryDecoder::new([source]),
                    RubatoResamplerConfig::new(AudioFormat {
                        sample_rate: 48_000,
                        channels: 2,
                    }),
                )
                .expect("resampling decoder");
                let mut output = Vec::new();
                loop {
                    match decoder.poll_decode().expect("decode") {
                        DecodePoll::Chunk(chunk) => {
                            output.extend_from_slice(&chunk.samples_interleaved);
                        }
                        DecodePoll::NeedMore => panic!("memory decoder should not need more data"),
                        DecodePoll::End => return output,
                    }
                }
            };

            let mono_first = drain(1, mono);
            let duplicate_stereo = drain(2, stereo);
            assert_eq!(mono_first.len(), duplicate_stereo.len());
            // SIMD reduction order can differ by ~1-2 f32 ULPs between 1-channel and 2-channel
            // resampling paths in rubato >= 5.2; verify exact stereo symmetry and tight parity.
            assert!(
                mono_first
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .all(|frame| frame[0] == frame[1])
            );
            let max_diff = mono_first
                .iter()
                .zip(duplicate_stereo.iter())
                .map(|(left, right)| (left - right).abs())
                .fold(0.0_f32, f32::max);
            assert!(
                max_diff <= 1e-6,
                "expected mono-first resampling to match duplicate stereo within 1e-6, got max_diff={max_diff}"
            );
        }

        #[test]
        fn resampling_decoder_passes_through_matching_sample_rate() {
            let source = DecodedChunk {
                sample_rate: 48_000,
                channels: 1,
                samples_interleaved: vec![0.25, -0.25],
            };
            let mut decoder = RubatoResamplingDecoder::new(
                MemoryDecoder::new([source]),
                RubatoResamplerConfig::new(AudioFormat {
                    sample_rate: 48_000,
                    channels: 2,
                }),
            )
            .expect("resampling decoder");

            let chunk = match decoder.poll_decode().expect("decode") {
                DecodePoll::Chunk(chunk) => chunk,
                other => panic!("unexpected poll: {other:?}"),
            };

            assert_eq!(chunk.samples_interleaved, vec![0.25, 0.25, -0.25, -0.25]);
            assert_eq!(decoder.poll_decode().expect("end"), DecodePoll::End);
        }

        #[test]
        fn resampling_decoder_reuses_recycled_output_allocation() {
            let source = || DecodedChunk {
                sample_rate: 44_100,
                channels: 2,
                samples_interleaved: vec![0.25; DEFAULT_CHUNK_FRAMES * 2],
            };
            let mut decoder = RubatoResamplingDecoder::new(
                MemoryDecoder::new([source(), source()]),
                RubatoResamplerConfig::new(AudioFormat {
                    sample_rate: 48_000,
                    channels: 2,
                }),
            )
            .expect("resampling decoder");

            let first = match decoder.poll_decode().expect("first output") {
                DecodePoll::Chunk(chunk) => chunk,
                other => panic!("expected first output, got {other:?}"),
            };
            let first_allocation = first.samples_interleaved.as_ptr();
            decoder.recycle(first);

            let second = match decoder.poll_decode().expect("second output") {
                DecodePoll::Chunk(chunk) => chunk,
                other => panic!("expected second output, got {other:?}"),
            };
            assert_eq!(second.samples_interleaved.as_ptr(), first_allocation);
        }

        #[test]
        fn resampling_decoder_does_not_retain_oversized_recycled_buffers() {
            let mut decoder = RubatoResamplingDecoder::new(
                MemoryDecoder::new(std::iter::empty::<DecodedChunk>()),
                RubatoResamplerConfig::new(AudioFormat {
                    sample_rate: 48_000,
                    channels: 2,
                }),
            )
            .expect("resampling decoder");

            decoder.recycle_buffer(Vec::with_capacity(MAX_RECYCLED_BUFFER_SAMPLES + 1));

            assert!(decoder.recycled_buffers.is_empty());
        }
    }
}

pub use rubato_backend::{RubatoResamplerConfig, RubatoResamplingDecoder};
