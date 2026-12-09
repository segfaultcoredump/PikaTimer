/*
 * Copyright (C) 2026 John Garner <segfaultcoredump@gmail.com>
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package org.pikatimer.participant.rsu;

import java.net.http.HttpResponse;
import org.json.JSONArray;
import org.json.JSONObject;

/**
 * An error returned by the RunSignUp API.
 *
 * RSU reports errors as
 * {"error":{"error_code":17,"error_msg":"..."},"error_details":[{"error_msg":"..."}]}
 * Some errors (e.g. invalid API caller credentials) come back with an
 * HTTP 400, others (e.g. key authentication failed) with an HTTP 200.
 */
record RSUError(int status, int code, String message, String details) {

    static final int CODE_KEY_AUTH_FAILED = 6;
    static final int CODE_INVALID_CALLER = 17;
    static final int CODE_RESULTS_RESTRICTED = 414;

    /**
     * Parses the RSU response. Returns null if the response is a
     * successful (HTTP 200) response without an error object.
     */
    static RSUError from(HttpResponse<String> response) {
        return from(response.statusCode(), response.body());
    }

    static RSUError from(int status, String body) {
        String b = body == null ? "" : body.strip();
        int code = 0;
        String msg = null;
        StringBuilder details = new StringBuilder();

        if (b.startsWith("{")) {
            try {
                JSONObject json = new JSONObject(b);
                Object err = json.opt("error");
                if (err instanceof JSONObject e) {
                    code = e.optInt("error_code", 0);
                    msg = e.optString("error_msg", null);
                } else if (err != null && err != JSONObject.NULL) {
                    msg = err.toString();
                }
                Object det = json.opt("error_details");
                if (det instanceof JSONArray a) {
                    for (int i = 0; i < a.length(); i++) {
                        Object d = a.opt(i);
                        String s = (d instanceof JSONObject o) ? o.optString("error_msg", o.toString()) : String.valueOf(d);
                        if (s != null && !s.isBlank()) {
                            if (details.length() > 0) details.append(' ');
                            details.append(s.strip());
                        }
                    }
                } else if (det instanceof JSONObject o) {
                    details.append(o.optString("error_msg", o.toString()));
                } else if (det != null && det != JSONObject.NULL) {
                    details.append(det.toString());
                }
                if (msg == null && details.length() > 0) {
                    msg = details.toString();
                    details.setLength(0);
                }
            } catch (Exception ignored) {
                // not JSON, fall through
            }
        }

        if (msg == null || msg.isBlank()) {
            if (status == 200) return null;
            msg = "HTTP " + status + (b.isEmpty() ? "" : ": " + (b.length() > 200 ? b.substring(0, 200) + "..." : b));
        }
        return new RSUError(status, code, msg.strip(), details.toString());
    }

    /**
     * An error for a request that never got a response from RSU
     * (connection refused, timeout, etc).
     */
    static RSUError network(String message) {
        return new RSUError(0, 0, "Unable to reach RunSignUp: " + message, "");
    }

    static RSUError unexpected(int status, String body) {
        String b = body == null ? "" : body.strip();
        return new RSUError(status, 0, "Unexpected response from RunSignUp", b.length() > 200 ? b.substring(0, 200) + "..." : b);
    }

    /**
     * True if trying the same request again later may work
     * (rate limited, RSU temporarily unavailable, or a network problem).
     */
    boolean isRetryable() {
        return status == 0 || status == 429 || status == 502 || status == 503 || status == 504;
    }

    /**
     * True if the error is not specific to the data we sent, so every
     * other request would fail the same way (bad credentials, rate limited,
     * RSU down, no network). Callers should stop instead of carrying on
     * through the rest of their work.
     */
    boolean isSystemic() {
        return isCallerError() || isAuthError() || isRetryable() || status >= 500;
    }

    boolean isCallerError() {
        return code == CODE_INVALID_CALLER;
    }

    /**
     * True if this looks like the API key/secret or login was rejected
     * (as opposed to the caller registration or some other error).
     */
    boolean isAuthError() {
        return code == CODE_KEY_AUTH_FAILED || (code == 0 && (status == 401 || status == 403));
    }

    String hint() {
        return switch (code) {
            case CODE_INVALID_CALLER -> "Check the API Caller Token / Secret.";
            case CODE_KEY_AUTH_FAILED -> "Check the API Key / Secret.";
            default -> null;
        };
    }

    /**
     * A message suitable for showing to the user
     */
    String userMessage() {
        StringBuilder s = new StringBuilder(message);
        if (!details.isBlank()) s.append(' ').append(details);
        if (hint() != null) s.append(" (").append(hint()).append(')');
        return s.toString();
    }

    @Override
    public String toString() {
        return "RSU error " + (code == 0 ? "" : code + " ") + "(HTTP " + status + "): " + message + (details.isBlank() ? "" : " " + details);
    }
}
