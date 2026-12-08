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

import java.net.URLEncoder;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;

/**
 * RunSignUp API caller registration credentials.
 *
 * As of Jan 1, 2027 every RSU API request must identify the registered
 * integration making the call: the caller token goes in the rsu_api_reg
 * GET parameter and the caller secret in the X-RSU-API-REG-SECRET header.
 * This is in addition to the normal API key/secret or OAuth authentication.
 * See https://runsignup.com/API/ChangeLog
 */
record RSUCaller(String reg, String secret) {

    static final RSUCaller NONE = new RSUCaller(null, null);

    static RSUCaller of(String reg, String secret) {
        return new RSUCaller(reg == null ? null : reg.trim(), secret == null ? null : secret.trim());
    }

    boolean hasReg() {
        return reg != null && !reg.isBlank();
    }

    boolean hasSecret() {
        return secret != null && !secret.isBlank();
    }

    /**
     * Appends the rsu_api_reg parameter to the url and sets the
     * X-RSU-API-REG-SECRET header. Blank values are skipped.
     */
    HttpRequest.Builder apply(StringBuilder url, HttpRequest.Builder builder) {
        if (hasReg()) {
            url.append(url.indexOf("?") >= 0 ? '&' : '?')
               .append("rsu_api_reg=").append(URLEncoder.encode(reg, StandardCharsets.UTF_8));
        }
        if (hasSecret()) builder.header("X-RSU-API-REG-SECRET", secret);
        return builder;
    }

    /**
     * Applies the caller credentials to a request that has no other
     * query-string auth and returns the request builder with the uri set.
     */
    HttpRequest.Builder newRequest(String url) {
        StringBuilder u = new StringBuilder(url);
        HttpRequest.Builder builder = HttpRequest.newBuilder();
        apply(u, builder);
        return builder.uri(java.net.URI.create(u.toString()));
    }

    @Override
    public String toString() {
        return "RSUCaller[reg=" + (hasReg() ? reg : "") + ", secret=" + RSUOAuthClient.mask(secret) + "]";
    }
}
