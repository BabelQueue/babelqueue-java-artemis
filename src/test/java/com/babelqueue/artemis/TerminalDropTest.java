package com.babelqueue.artemis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.babelqueue.Envelope;
import com.babelqueue.EnvelopeCodec;
import com.babelqueue.UnknownUrnException;
import com.babelqueue.UnknownUrnStrategy;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageProducer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** ADR-0044: a message the consumer would dead-letter but cannot (no DLQ) is acknowledged and dropped with one warning. */
class TerminalDropTest {

    private static final String URN = "urn:babel:orders:created";

    private final List<String> warnings = new ArrayList<>();

    private static Envelope envelope(int attempts) {
        Envelope base = EnvelopeCodec.make(URN, Map.of("order_id", 1), "orders", "trace-1");
        return new Envelope(base.job(), base.traceId(), base.data(), base.meta(), attempts, base.deadLetter());
    }

    private static TextMessage incoming(String text, String jmsType, int deliveryCount) throws Exception {
        TextMessage message = mock(TextMessage.class);
        when(message.getText()).thenReturn(text);
        when(message.getJMSType()).thenReturn(jmsType);
        Queue queue = mock(Queue.class);
        when(queue.getQueueName()).thenReturn("orders");
        when(message.getJMSDestination()).thenReturn(queue);
        if (deliveryCount > 0) {
            when(message.propertyExists("JMSXDeliveryCount")).thenReturn(true);
            when(message.getIntProperty("JMSXDeliveryCount")).thenReturn(deliveryCount);
        }
        return message;
    }

    private static MessageConsumer consumerWith(Message message) throws Exception {
        MessageConsumer consumer = mock(MessageConsumer.class);
        when(consumer.receive(anyLong())).thenReturn(message);
        return consumer;
    }

    private ArtemisConsumer.Builder builder(Message message, Session session) throws Exception {
        return ArtemisConsumer.builder(consumerWith(message), session).warnSink(warnings::add);
    }

    private void assertOneWarning(String... fragments) {
        assertEquals(1, warnings.size(), warnings.toString());
        for (String fragment : fragments) {
            assertTrue(warnings.get(0).contains(fragment), fragment + " missing in: " + warnings.get(0));
        }
    }

    @Test
    void exhaustedWithNoDlqAcknowledgesAndLogsExhausted() throws Exception {
        Envelope env = envelope(2);
        TextMessage message = incoming(EnvelopeCodec.encode(env), URN, 1);
        Session session = mock(Session.class);

        builder(message, session).maxTries(3)
            .handler(URN, (e, m) -> { throw new IllegalStateException("boom"); })
            .build().poll();

        verify(message).acknowledge();
        verify(session, never()).recover();
        assertOneWarning("Terminal drop:", "reason=exhausted", "meta_id=" + env.meta().id(), "trace_id=trace-1",
            "queue=orders", "attempts=3");
    }

    @Test
    void retryBelowTheCapRecoversAndDoesNotWarn() throws Exception {
        TextMessage message = incoming(EnvelopeCodec.encode(envelope(0)), URN, 1);
        Session session = mock(Session.class);

        builder(message, session).maxTries(3)
            .handler(URN, (e, m) -> { throw new IllegalStateException("boom"); })
            .build().poll();

        verify(session).recover();
        verify(message, never()).acknowledge();
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void exhaustedWithADlqIsDeadLetteredNotDropped() throws Exception {
        TextMessage message = incoming(EnvelopeCodec.encode(envelope(2)), URN, 1);
        Session session = mock(Session.class);
        when(session.createQueue("orders.dlq")).thenReturn(mock(Queue.class));
        when(session.createTextMessage(any())).thenReturn(mock(TextMessage.class));
        MessageProducer dlq = mock(MessageProducer.class);

        builder(message, session).maxTries(3).deadLetterQueue(dlq, "orders.dlq")
            .handler(URN, (e, m) -> { throw new IllegalStateException("boom"); })
            .build().poll();

        verify(dlq).send(any(Queue.class), any(Message.class));
        verify(message).acknowledge();
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void deadLetterStrategyWithNoDlqAcknowledgesAndLogsDeadLetterDisabled() throws Exception {
        Envelope env = envelope(1);
        TextMessage message = incoming(EnvelopeCodec.encode(env), URN, 1);
        Session session = mock(Session.class);

        builder(message, session).unknownUrn(UnknownUrnStrategy.DEAD_LETTER).build().poll();

        verify(message).acknowledge();
        verify(session, never()).createQueue(any());
        assertOneWarning("reason=dead_letter_disabled", "meta_id=" + env.meta().id(), "trace_id=trace-1",
            "queue=orders", "attempts=1");
    }

    @Test
    void poisonWithNoDlqAcknowledgesAndLogsDeadLetterDisabledWithEmptyIds() throws Exception {
        TextMessage message = incoming("not-json", URN, 3);

        builder(message, mock(Session.class)).build().poll();

        verify(message).acknowledge();
        assertOneWarning("reason=dead_letter_disabled", "meta_id= ", "trace_id= ", "queue=orders", "attempts=2");
    }

    @Test
    void versionGatedWithNoDlqAcknowledgesAndLogsWithoutDecodingTheBody() throws Exception {
        Envelope env = envelope(0);
        TextMessage message = incoming(EnvelopeCodec.encode(env), URN, 1);
        when(message.getStringProperty("bq_schema_version")).thenReturn("2");
        when(message.getJMSCorrelationID()).thenReturn("corr-trace");

        builder(message, mock(Session.class)).build().poll();

        verify(message).acknowledge();
        verify(message, never()).getText(); // §7.7: not even the log reads the body
        assertOneWarning("reason=dead_letter_disabled", "meta_id= ", "trace_id=corr-trace", "queue=orders");
        assertTrue(!warnings.get(0).contains(env.meta().id()), warnings.get(0));
        assertTrue(!warnings.get(0).contains("attempts="), warnings.get(0));
    }

    @Test
    void explicitDeleteDoesNotWarn() throws Exception {
        TextMessage message = incoming(EnvelopeCodec.encode(envelope(0)), URN, 1);

        builder(message, mock(Session.class)).unknownUrn(UnknownUrnStrategy.DELETE).build().poll();

        verify(message).acknowledge();
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void unknownUrnUnderFailIsLeftToTheBrokerAndDoesNotWarn() throws Exception {
        TextMessage message = incoming(EnvelopeCodec.encode(envelope(0)), URN, 1);

        ArtemisConsumer worker = builder(message, mock(Session.class)).build();

        assertThrows(UnknownUrnException.class, worker::poll);
        verify(message, never()).acknowledge();
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void theWarningIsWrittenOnlyAfterTheAcknowledgementSucceeded() throws Exception {
        TextMessage message = incoming(EnvelopeCodec.encode(envelope(2)), URN, 1);
        doThrow(new JMSException("ack failed")).when(message).acknowledge();

        ArtemisConsumer worker = builder(message, mock(Session.class)).maxTries(3)
            .handler(URN, (e, m) -> { throw new IllegalStateException("boom"); })
            .build();

        assertThrows(JMSException.class, worker::poll);
        assertTrue(warnings.isEmpty(), warnings.toString());
    }

    @Test
    void aThrowingWarnSinkNeverReachesTheSettlePath() throws Exception {
        TextMessage message = incoming(EnvelopeCodec.encode(envelope(2)), URN, 1);

        ArtemisConsumer.builder(consumerWith(message), mock(Session.class))
            .warnSink(line -> { throw new IllegalStateException("sink down"); })
            .maxTries(3)
            .handler(URN, (e, m) -> { throw new IllegalStateException("boom"); })
            .build().poll();

        verify(message).acknowledge();
    }

    // -- the DLQ record survives a handler message the encoder would refuse (core >= 1.17) -----

    @Test
    void anUnpairedSurrogateInAHandlerMessageNeverStopsTheDlqWrite() throws Exception {
        TextMessage message = incoming(EnvelopeCodec.encode(envelope(2)), URN, 1);
        Session session = mock(Session.class);
        org.mockito.ArgumentCaptor<String> sent = org.mockito.ArgumentCaptor.forClass(String.class);
        when(session.createQueue("orders.dlq")).thenReturn(mock(Queue.class));
        when(session.createTextMessage(sent.capture())).thenReturn(mock(TextMessage.class));
        MessageProducer dlq = mock(MessageProducer.class);

        builder(message, session).maxTries(3).deadLetterQueue(dlq, "orders.dlq")
            .handler(URN, (e, m) -> { throw new IllegalStateException("bad \ud800 text and \udc00 end"); })
            .build().poll();

        verify(dlq).send(any(Queue.class), any(Message.class));
        verify(message).acknowledge();
        verify(session, never()).recover();
        assertEquals("bad \ufffd text and \ufffd end", EnvelopeCodec.decode(sent.getValue()).deadLetter().error());
    }

    @Test
    void safeTextReplacesOnlyUnpairedSurrogates() {
        assertEquals(null, ArtemisConsumer.safeText(null));
        assertEquals("plain", ArtemisConsumer.safeText("plain"));
        assertEquals("pair \ud83d\ude00 kept", ArtemisConsumer.safeText("pair \ud83d\ude00 kept"));
        assertEquals("\ufffd", ArtemisConsumer.safeText("\ud800"));
        assertEquals("\ufffd", ArtemisConsumer.safeText("\udc00"));
        assertEquals("\ufffd\ufffd", ArtemisConsumer.safeText("\udc00\ud800"));
        assertEquals("a\ufffdb\ud83d\ude00", ArtemisConsumer.safeText("a\ud800b\ud83d\ude00"));
    }

    @Test
    void thePoisonRecordSurvivesAnUnpairedSurrogateInTheCauseMessage() {
        String record = ArtemisConsumer.poisonRecord("not-json".getBytes(java.nio.charset.StandardCharsets.UTF_8), "orders", 0,
            new IllegalStateException("bad \ud800 cause"));

        assertEquals("bad \ufffd cause", EnvelopeCodec.decode(record).deadLetter().error());
    }
}
