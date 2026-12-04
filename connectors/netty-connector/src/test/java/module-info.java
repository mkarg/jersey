/*
 * Copyright (c) 2026 Contributors to the Eclipse Foundation.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v 2.0, which is available at
 * http://www.eclipse.org/legal/epl-2.0.
 *
 * This Source Code may also be made available under the following Secondary
 * Licenses when the conditions for such availability set forth in the
 * Eclipse Public License v 2.0 are satisfied: GNU General Public License,
 * version 2 with the GNU Classpath Exception, which is available at
 * https://www.gnu.org/software/classpath/license.html.
 *
 * SPDX-License-Identifier: EPL-2.0 OR GPL-2.0 WITH Classpath-exception-2.0
 */

/**
 * The test module of the connector: it patches the module of the main code with the test
 * requirements - the test classes share the module's packages, so this descriptor carries
 * the same module name and the tests' requirements (the unit framework, the grizzly based
 * test server of the suite, and the grizzly HTTP/2 server of the soak) on top of the main
 * descriptor's own.
 */
module org.glassfish.jersey.netty.connector {
    requires java.logging;

    requires jakarta.ws.rs;
    requires jakarta.inject;

    requires io.netty.buffer;
    requires io.netty.handler;
    requires io.netty.handler.proxy;
    requires io.netty.codec;
    requires io.netty.codec.http;
    requires io.netty.codec.http2;
    requires io.netty.common;
    requires io.netty.resolver;
    requires io.netty.transport;

    requires org.junit.jupiter.api;
    requires org.junit.jupiter.engine;
    requires org.hamcrest;

    requires org.glassfish.grizzly;
    requires org.glassfish.grizzly.http;
    requires org.glassfish.grizzly.http.server;
    requires org.glassfish.grizzly.http2;

    requires org.glassfish.jersey.tests.framework.core;
    requires org.glassfish.jersey.tests.framework.provider.grizzly;
    requires org.glassfish.jersey.tests.framework.provider.jetty;

    requires org.glassfish.jersey.core.common;
    requires org.glassfish.jersey.core.client;
    requires org.glassfish.jersey.core.server;

    exports org.glassfish.jersey.netty.connector;
    exports org.glassfish.jersey.netty.connector.internal;
}
