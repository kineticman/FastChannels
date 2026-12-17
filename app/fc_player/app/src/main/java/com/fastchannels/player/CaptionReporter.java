package com.fastchannels.player;

import android.os.Handler;
import android.os.Looper;
import android.os.SystemClock;
import android.util.Log;

import androidx.media3.common.C;
import androidx.media3.common.Player;
import androidx.media3.common.Tracks;
import androidx.media3.common.text.Cue;
import androidx.media3.common.text.CueGroup;

import org.json.JSONObject;

/**
 * Writes the captions on screen to the log, for a tuner that reads them over adb (ah4c) and
 * puts them into the encoder's stream as a real caption track.
 *
 * <p>Off until the reader runs {@code adb shell setprop log.tag.FCPlayer.CC VERBOSE}, so a
 * player nobody is reading behaves exactly as before. The property can be set while a channel
 * is already playing, so it is polled.
 *
 * <p>Lines are JSON: {@code {"n":1,"up":123,"t":"TEXT"}} for each change of the text on screen
 * (empty when it clears), and {@code {"track":true|false}} for whether this channel has
 * captions.
 */
final class CaptionReporter implements Player.Listener {
    private static final String TAG = "FCPlayer.CC";
    private static final long POLL_MS = 1000;
    // Repeated so a reader that attaches late, or reconnects, learns it.
    private static final long TRACK_REPEAT_MS = 5000;

    private final Player player;
    private final Runnable onChange;
    private final Handler handler = new Handler(Looper.getMainLooper());
    private final Runnable poll = this::poll;

    private boolean active;
    private boolean cuesSeen;
    private String lastText = "";
    private Boolean lastTrack;
    private long lastTrackAtMs;
    private int seq;

    /** @param onChange run when reporting starts or stops */
    CaptionReporter(Player player, Runnable onChange) {
        this.player = player;
        this.onChange = onChange;
        player.addListener(this);
        // Posted, not called: the first poll can run onChange, which reads this object back
        // from the Activity before the constructor has returned it.
        handler.post(poll);
    }

    boolean isActive() {
        return active;
    }

    /** A different channel: nothing learned about the last one applies. */
    void newTune() {
        // Said here: the clear that follows from the player matches the reset text below.
        if (active && !lastText.isEmpty()) report("");
        cuesSeen = false;
        lastText = "";
        lastTrack = null;
    }

    void release() {
        handler.removeCallbacks(poll);
    }

    private void poll() {
        boolean wanted = Log.isLoggable(TAG, Log.VERBOSE);
        if (wanted != active) {
            active = wanted;
            lastText = "";
            lastTrack = null;
            onChange.run();
            // A caption already up is no longer drawn, and would not be sent until it changed.
            if (active) onCues(player.getCurrentCues());
        }
        if (active) reportTrack();
        handler.postDelayed(poll, POLL_MS);
    }

    /**
     * Media3 offers a CEA-608 track for most streams whether or not any captions are in them,
     * so a track counts only once a caption has come out of it. Until then nothing is said.
     */
    private void reportTrack() {
        Tracks tracks = player.getCurrentTracks();
        if (tracks.isEmpty()) return;
        Boolean track = null;
        if (!tracks.containsType(C.TRACK_TYPE_TEXT)) track = false;
        else if (cuesSeen) track = true;
        if (track == null) return;
        long now = SystemClock.elapsedRealtime();
        if (track.equals(lastTrack) && now - lastTrackAtMs < TRACK_REPEAT_MS) return;
        lastTrack = track;
        lastTrackAtMs = now;
        Log.v(TAG, "{\"track\":" + track + "}");
    }

    @Override
    public void onCues(CueGroup group) {
        StringBuilder text = new StringBuilder();
        for (Cue cue : group.cues) {
            if (cue.text == null) continue;
            String row = cue.text.toString().trim();
            if (row.isEmpty()) continue;
            if (text.length() > 0) text.append('\n');
            text.append(row);
        }
        String now = text.toString();
        if (!now.isEmpty()) cuesSeen = true;
        if (!active || now.equals(lastText)) return;
        lastText = now;
        report(now);
    }

    private void report(String text) {
        Log.v(TAG, "{\"n\":" + (++seq) + ",\"up\":" + SystemClock.elapsedRealtime()
                + ",\"t\":" + JSONObject.quote(text) + "}");
    }
}
