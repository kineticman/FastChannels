package com.fastchannels.player;

import androidx.annotation.OptIn;
import androidx.media3.common.TrackGroup;
import androidx.media3.common.util.Clock;
import androidx.media3.common.util.UnstableApi;
import androidx.media3.exoplayer.source.chunk.MediaChunk;
import androidx.media3.exoplayer.source.chunk.MediaChunkIterator;
import androidx.media3.exoplayer.trackselection.AdaptiveTrackSelection;
import androidx.media3.exoplayer.upstream.BandwidthMeter;

import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * Stock adaptive selection, except that quality can rise again when playback sits less than one
 * segment behind live.
 *
 * Media3 only steps up when buffered >= 0.75 * (available - one segment). Closer to live than one
 * segment, both sides are negative and equal before the 0.75, so the test can never pass and the
 * first dip in quality is permanent. Seen 2026-12-25 on Sling, whose manifest numbering runs about
 * 4 s ahead of its media: one slow segment dropped A&E to 432p for 32 minutes at 1.9 s behind live
 * with bandwidth to spare. Reading a negative buffer as empty fixes only that case. Bandwidth still
 * decides which quality is picked, and with a segment or more available nothing changes.
 */
@OptIn(markerClass = UnstableApi.class)
final class LiveEdgeTrackSelection extends AdaptiveTrackSelection {

    static final class Factory extends AdaptiveTrackSelection.Factory {
        @Override
        protected AdaptiveTrackSelection createAdaptiveTrackSelection(TrackGroup group, int[] tracks,
                int type, BandwidthMeter bandwidthMeter,
                ImmutableList<AdaptationCheckpoint> adaptationCheckpoints) {
            return new LiveEdgeTrackSelection(group, tracks, type, bandwidthMeter, adaptationCheckpoints);
        }
    }

    private LiveEdgeTrackSelection(TrackGroup group, int[] tracks, int type,
            BandwidthMeter bandwidthMeter, List<AdaptationCheckpoint> adaptationCheckpoints) {
        super(group, tracks, type, bandwidthMeter,
                DEFAULT_MIN_DURATION_FOR_QUALITY_INCREASE_MS,
                DEFAULT_MAX_DURATION_FOR_QUALITY_DECREASE_MS,
                DEFAULT_MIN_DURATION_TO_RETAIN_AFTER_DISCARD_MS,
                DEFAULT_MAX_WIDTH_TO_DISCARD,
                DEFAULT_MAX_HEIGHT_TO_DISCARD,
                DEFAULT_BANDWIDTH_FRACTION,
                DEFAULT_BUFFERED_FRACTION_TO_LIVE_EDGE_FOR_QUALITY_INCREASE,
                adaptationCheckpoints, Clock.DEFAULT);
    }

    @Override
    public void updateSelectedTrack(long playbackPositionUs, long bufferedDurationUs,
            long availableDurationUs, List<? extends MediaChunk> queue,
            MediaChunkIterator[] mediaChunkIterators) {
        super.updateSelectedTrack(playbackPositionUs, Math.max(0, bufferedDurationUs),
                availableDurationUs, queue, mediaChunkIterators);
    }
}
