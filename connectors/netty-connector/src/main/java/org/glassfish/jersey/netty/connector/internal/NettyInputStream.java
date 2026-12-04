/*
 * Copyright (c) 2016, 2020 Oracle and/or its affiliates. All rights reserved.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v. 2.0, which is available at
 * http://www.eclipse.org/legal/epl-2.0.
 *
 * This Source Code may also be made available under the following Secondary
 * Licenses when the conditions for such availability set forth in the
 * Eclipse Public License v. 2.0 are satisfied: GNU General Public License,
 * version 2 with the GNU Classpath Exception, which is available at
 * https://www.gnu.org/software/classpath/license.html.
 *
 * SPDX-License-Identifier: EPL-2.0 OR GPL-2.0 WITH Classpath-exception-2.0
 */

package org.glassfish.jersey.netty.connector.internal;

import java.io.InputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;

import io.netty.buffer.ByteBuf;

/**
 * Input stream which servers as Request entity input.
 * <p>
 * Converts Netty NIO buffers to an input streams and stores them in the queue,
 * waiting for Jersey to process it.
 *
 * @author Pavel Bucek
 */
public class NettyInputStream extends InputStream {

    private volatile boolean end = false;
    private Throwable cause;

    /**
     * Notified about the number of bytes consumed by the reader, so the producer can pace itself (the
     * HTTP/2 flow control defers the window updates until the reader consumed the bytes). Invoked on
     * the reader thread, so the implementation must hop to its own thread as needed.
     */
    public interface ConsumedCallback {

        /**
         * @param consumed the number of bytes the reader consumed.
         */
        void onConsumed(int consumed);
    }

    private final ArrayDeque<ByteBuf> isList;
    private ByteBuf current;
    private ByteBuffer buffer;

    private byte[] ONE_BYTE;
    private boolean reading;

    private ConsumedCallback consumedCallback;

    /** Signals that the stream was abandoned before its end (close without the full body). */
    private Runnable abandonedCallback;

    /** The size of {@link #current} when it was taken from the queue. */
    private int currentSize;
    /** The number of bytes of {@link #current} already reported as consumed. */
    private int reportedForCurrent;

    public NettyInputStream() {
        this.isList = new ArrayDeque<>();
    }

    /**
     * Sets the consumed-bytes notification, or {@code null} for no notification. The number of the
     * reported bytes always matches the published byte counts, i.e. the notifications of a fully
     * consumed stream add up to exactly the number of the published bytes.
     *
     * @param consumedCallback the callback, or {@code null}.
     */
    public void setConsumedCallback(ConsumedCallback consumedCallback) {
        this.consumedCallback = consumedCallback;
    }

    /**
     * Sets the callback that is run when the stream is abandoned (the stream is closed before
     * its end arrived). The callback must deprioritize the HTTP/2 stream, so the server's fair
     * share scheduling spends the connection window on the live streams while the abandoned
     * stream drains its remaining body in the background.
     *
     * @param abandonedCallback the callback, or {@code null}.
     */
    public void setAbandonedCallback(Runnable abandonedCallback) {
        this.abandonedCallback = abandonedCallback;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
       if (current == null) {
          buffer = awaitNext();
          if (buffer == null) {
             // assert: end is true
             if (cause == null) {
                return -1;
             }

             throw new IOException(cause);
          }
       }

       int rem = buffer.remaining();
       if (rem < len) {
          len = rem;
       }
       buffer.get(b, off, len);
       reportConsumed();
       if (rem == len) {
          releaseByteBuf();
       }

       return len;
    }

    @Override
    public int read() throws IOException {
       if (ONE_BYTE == null) {
          ONE_BYTE = new byte[1];
       }
       int r = read(ONE_BYTE, 0, 1);
       if (r < 0) {
          return r;
       }

       return ONE_BYTE[0] & 0xff;
    }

    @Override
    public void close() {

        // the current buffer is discarded without being read to its end: its unread bytes are
        // credited to the flow control now (releaseByteBuf below clears the counters, so the
        // remainder has to be reported before), otherwise the shared connection window of the
        // multiplexed HTTP/2 would never be updated for them
        reportConsumed(current == null || buffer == null ? 0 : currentSize - buffer.remaining() - reportedForCurrent);

        // the stream is abandoned while it is still open (its end has not arrived): its
        // remaining body drains on through the flow control credit (bounded by the window), but
        // it must not compete for the connection's fair share anymore - the live streams of
        // the connection have to receive the window, not a body nobody reads
        final boolean abandoned = !end && abandonedCallback != null;

        releaseByteBuf();

        cleanup(true);

        if (abandoned) {
            abandonedCallback.run();
        }
    }

    private void releaseByteBuf() {
        if (current != null) {
            current.release();
        }

        current = null;
        buffer = null;
        currentSize = 0;
        reportedForCurrent = 0;
    }

    protected synchronized ByteBuffer awaitNext() {
       while (isList.isEmpty()) {
          if (end) {
             return null;
          }

          try {
             reading = true;
             wait();
             reading = false;
          } catch (InterruptedException ie) {
             // waiting uninterruptibly
          }
       }

       current = isList.poll();
       currentSize = current.readableBytes();
       reportedForCurrent = 0;
       return current.nioBuffer().asReadOnlyBuffer();
    }

    public void complete(Throwable cause) {
       this.cause = cause;
       cleanup(cause != null);
    }

    protected synchronized void cleanup(boolean drain) {
       if (drain) {
          while (!isList.isEmpty()) {
             final ByteBuf discarded = isList.poll();
             reportConsumed(discarded.readableBytes());
             discarded.release();
          }
          // the partially consumed current buffer is discarded too: its remaining bytes count as
          // consumed as well, so the pending window updates can be flushed
          reportConsumed(current == null ? 0 : currentSize - buffer.remaining() - reportedForCurrent);
       }

       end = true;

       if (reading) {
          notifyAll();
       }
    }

    @Override
    public int available() throws IOException {
        return buffer == null ? 0 : buffer.remaining();
    }

    public synchronized void publish(ByteBuf content) {
       if (end || content.nioBuffer().remaining() == 0) {
          // the discarded bytes are credited to the flow control too, otherwise the shared
          // connection window of the multiplexed HTTP/2 would never be updated for them
          reportConsumed(content.readableBytes());
          content.release();
          return;
       }

       isList.add(content);
       if (reading) {
          notifyAll();
       }
    }

    /**
     * Reports the bytes of the current buffer the reader consumed so far.
     */
    private void reportConsumed() {
       if (buffer == null) {
          return;
       }
       reportConsumed(currentSize - buffer.remaining() - reportedForCurrent);
    }

    /**
     * Reports the given number of the consumed bytes to the callback, if one is set.
     *
     * @param consumed the number of consumed bytes, possibly zero or negative when called
     * repeatedly (only the increments are reported).
     */
    private void reportConsumed(int consumed) {
       if (consumed <= 0 || consumedCallback == null) {
          if (consumed > 0) {
              reportedForCurrent += consumed;
          }
          return;
       }
       reportedForCurrent += consumed;
       consumedCallback.onConsumed(consumed);
    }

    public void clear() {
        end = false;
        reading = false;

        cause = null;
        buffer = null;
        current = null;

        isList.clear();
    }
}
