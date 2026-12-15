package com.uzi.labs.connector.rabbitmq;

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

import com.ibm.connectors.AbstractInputConnector;
import com.ibm.connectors.ConnectorException;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownSignalException;
import com.uzi.labs.connector.rabbitmq.RabbitMqConnection.AckMode;

/**
 * Consumes messages from one RabbitMQ queue and passes each one to the message flow.
 *
 * <p>Lifecycle (called by ACE): {@link #onInitialise()} reads the node properties,
 * {@link #start()} connects and starts consuming, {@link #stop()} closes gracefully,
 * {@link #terminate()} aborts immediately.</p>
 *
 * <p>Reconnecting is done only by this class: the client's own automatic and topology
 * recovery are always switched off. When the broker closes the connection or channel, or
 * cancels the consumer, the connector reconnects after 5s, 10s, 15s ... up to 60s, then
 * every 60s until it succeeds or is stopped. The same schedule is used when the first
 * connection in {@link #start()} fails.</p>
 */
public class RabbitMqInputConnector extends AbstractInputConnector {

	/** First reconnect delay, and the amount each later delay grows by. */
	static final long RECONNECT_STEP_SECONDS = 5;
	/** Longest reconnect delay; after reaching it, every attempt waits this long. */
	static final long RECONNECT_MAX_SECONDS = 60;
	/** How long stop() waits for the broker to confirm the connection close. */
	private static final int CLOSE_TIMEOUT_MS = 5_000;

	/** Converts a String property into a setting of RabbitMqConnection. */
	private interface Setter {
		void set(RabbitMqConnection c, String value) throws ConnectorException;
	}

	/** Node property name → setter. Properties that are null or blank keep their default. */
	private static final Map<String, Setter> PROPERTY_SETTERS = new LinkedHashMap<>();
	static {
		PROPERTY_SETTERS.put("connectionName", RabbitMqConnection::setConnectionName);
		PROPERTY_SETTERS.put("saslMechanism", RabbitMqConnection::setSaslMechanism);
		PROPERTY_SETTERS.put("requestedHeartbeat", RabbitMqConnection::setRequestedHeartbeat);
		PROPERTY_SETTERS.put("connectionTimeout", RabbitMqConnection::setConnectionTimeout);
		PROPERTY_SETTERS.put("queueType", RabbitMqConnection::setQueueType);
		PROPERTY_SETTERS.put("queueName", RabbitMqConnection::setQueueName);
		PROPERTY_SETTERS.put("queueDurable", RabbitMqConnection::setQueueDurable);
		PROPERTY_SETTERS.put("queueExclusive", RabbitMqConnection::setQueueExclusive);
		PROPERTY_SETTERS.put("queueAutoDelete", RabbitMqConnection::setQueueAutoDelete);
		PROPERTY_SETTERS.put("consumerTag", RabbitMqConnection::setConsumerTag);
		PROPERTY_SETTERS.put("ackMode", RabbitMqConnection::setAckMode);
		PROPERTY_SETTERS.put("prefetchCount", RabbitMqConnection::setPrefetchCount);
		PROPERTY_SETTERS.put("messageSize", RabbitMqConnection::setMessageSize);
	}

	/**
	 * Former node properties now read from the environment by
	 * {@link RabbitMqConnection#loadFromEnvironment()}; a node value is ignored with a warning.
	 */
	private static final String[] ENV_ONLY_PROPERTIES = { "host", "port", "virtualHost",
			"useTls", "tlsProtocol", "hostnameVerification",
			"clientKeystorePath", "clientKeystoreType", "truststorePath", "truststoreType" };

	/** Properties the connector overrides because it does its own reconnecting. */
	private static final String[] IGNORED_RECOVERY_PROPERTIES =
			{ "automaticRecoveryEnabled", "topologyRecoveryEnabled", "networkRecoveryInterval" };

	private final Object lock = new Object();

	private RabbitMqConnection config;

	// All guarded by lock.
	private boolean started;
	private Connection connection;
	private Channel channel;
	private String activeConsumerTag;
	/** Bumped on every connect and disconnect, so events from an old connection are ignored. */
	private long generation;
	private int failedAttempts;
	private ScheduledExecutorService reconnectExecutor;
	private ScheduledFuture<?> pendingReconnect;

	public RabbitMqInputConnector() {
		super();
	}

	// =====================================================================
	// ACE lifecycle
	// =====================================================================

	/**
	 * Reads the node properties, then the broker address and the credentials (SASL PLAIN) or
	 * TLS settings (SASL EXTERNAL, or PLAIN with TLS) from the environment, and validates.
	 */
	@Override
	protected void onInitialise() throws Exception {
		RabbitMqConnection c = new RabbitMqConnection();
		for (Map.Entry<String, Setter> e : PROPERTY_SETTERS.entrySet()) {
			String value = getProperty(e.getKey());
			if (value != null && !value.trim().isEmpty()) {
				e.getValue().set(c, value);
			}
		}
		c.loadFromEnvironment(); // needs saslMechanism, set above
		for (String name : ENV_ONLY_PROPERTIES) {
			String value = getProperty(name);
			if (value != null && !value.trim().isEmpty()) {
				log(Level.WARNING, "Property " + name + " is ignored: it is read from an environment variable");
			}
		}
		for (String name : IGNORED_RECOVERY_PROPERTIES) {
			String value = getProperty(name);
			if (value != null && !value.trim().isEmpty()) {
				log(Level.WARNING, "Property " + name + "=" + value
						+ " is ignored: the connector reconnects by itself and turns client recovery off");
			}
		}
		c.setAutomaticRecoveryEnabled("false");
		c.setTopologyRecoveryEnabled("false");
		c.validate();
		config = c;
		log(Level.INFO, "Initialised: " + c);
	}

	@Override
	public boolean isStarted() {
		synchronized (lock) {
			return started;
		}
	}

	/**
	 * Connects, creates the queue if it is missing, and starts consuming. If RabbitMQ cannot be
	 * reached or the queue cannot be checked or created, logs the failure, returns, and keeps
	 * retrying in the background.
	 */
	@Override
	public void start() throws ConnectorException {
		if (config == null) throw new ConnectorException("start() called before the connector was initialised");
		synchronized (lock) {
			if (started) return;
			started = true;
			failedAttempts = 0;
			reconnectExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
				Thread t = new Thread(r, "RabbitMqInputConnector-reconnect-" + getName());
				t.setDaemon(true);
				return t;
			});
		}
		try {
			connect();
		} catch (ConnectorException e) {
			log(Level.WARNING, e.getMessage()
					+ ". Retrying in the background.");
			synchronized (lock) {
				scheduleReconnectLocked();
			}
		}
	}

	/** Cancels the consumer and closes the channel and connection gracefully. */
	@Override
	public void stop() throws ConnectorException {
		Connection conn;
		Channel ch;
		String tag;
		synchronized (lock) {
			if (!started) return;
			started = false;
			generation++;
			cancelPendingReconnectLocked();
			reconnectExecutor.shutdownNow();
			reconnectExecutor = null;
			conn = connection;
			ch = channel;
			tag = activeConsumerTag;
			connection = null;
			channel = null;
			activeConsumerTag = null;
		}
		if (ch != null && ch.isOpen() && tag != null) {
			try {
				ch.basicCancel(tag);
			} catch (IOException | RuntimeException e) {
				log(Level.FINE, "Cancelling consumer " + tag + " failed: " + e);
			}
		}
		closeChannelQuietly(ch);
		if (conn != null) {
			try {
				if (conn.isOpen()) conn.close(CLOSE_TIMEOUT_MS);
			} catch (IOException | RuntimeException e) {
				log(Level.FINE, "Graceful close failed, aborting: " + e);
				conn.abort(CLOSE_TIMEOUT_MS);
			}
		}
		log(Level.INFO, "Stopped consuming from '" + config.getQueueName() + "'");
	}

	/** Drops the channel and connection immediately, without waiting for the broker. */
	@Override
	public void terminate() throws ConnectorException {
		Connection conn;
		synchronized (lock) {
			started = false;
			generation++;
			cancelPendingReconnectLocked();
			if (reconnectExecutor != null) {
				reconnectExecutor.shutdownNow();
				reconnectExecutor = null;
			}
			conn = connection;
			connection = null;
			channel = null;
			activeConsumerTag = null;
		}
		if (conn != null) conn.abort(0); // also drops its channels
		super.terminate();
	}

	// =====================================================================
	// Connecting
	// =====================================================================

	/** Opens connection and channel, creates the queue if missing and starts the consumer. */
	private void connect() throws ConnectorException {
		Connection conn = RabbitMQHelpers.createConnection(config);
		try {
			ensureQueueExists(conn);

			Channel ch = RabbitMQHelpers.createChannel(conn);
			if (config.getPrefetchCount() > 0) ch.basicQos(config.getPrefetchCount());

			long gen;
			synchronized (lock) {
				if (!started) { // stop() or terminate() ran while we were connecting
					conn.abort(0);
					return;
				}
				gen = ++generation;
				connection = conn;
				channel = ch;
				failedAttempts = 0;
			}

			conn.addShutdownListener(cause -> onShutdown(gen, "connection closed", cause));
			ch.addShutdownListener(cause -> onShutdown(gen, "channel closed", cause));

			boolean autoAck = config.getAckMode() == AckMode.AUTO;
			String tag = ch.basicConsume(config.getQueueName(), autoAck, config.getConsumerTag(),
					new QueueConsumer(ch, gen));
			synchronized (lock) {
				if (gen == generation) activeConsumerTag = tag;
			}
			log(Level.INFO, "Connected to " + config.describeBroker() + ", consuming from '"
					+ config.getQueueName() + "' (consumer tag " + tag + ")");
		} catch (IOException | RuntimeException e) {
			conn.abort(0);
			synchronized (lock) {
				if (connection == conn) {
					connection = null;
					channel = null;
					activeConsumerTag = null;
				}
			}
			throw new ConnectorException("Cannot start consuming from '" + config.getQueueName() + "': "
					+ e.getMessage(), e);
		} catch (ConnectorException e) {
			conn.abort(0);
			throw e;
		}
	}

	/**
	 * Uses the queue if it exists (as it is, whatever its settings), otherwise creates it from
	 * the configured queueType, queueDurable, queueExclusive and queueAutoDelete.
	 *
	 * <p>A failed passive declare closes its channel, so each step uses a throw-away channel.
	 * Declaring only when the queue is missing avoids PRECONDITION_FAILED errors when an
	 * existing queue was created with different settings.</p>
	 */
	private void ensureQueueExists(Connection conn) throws ConnectorException {
		String queue = config.getQueueName();
		Channel probe = RabbitMQHelpers.createChannel(conn);
		try {
			AMQP.Queue.DeclareOk ok = probe.queueDeclarePassive(queue);
			log(Level.FINE, "Queue '" + queue + "' exists with " + ok.getMessageCount() + " messages ready");
			return;
		} catch (IOException e) {
			if (!isNotFound(e)) {
				throw new ConnectorException("Cannot check queue '" + queue + "' in virtual host '"
						+ config.getVirtualHost() + "': " + rootMessage(e), e);
			}
		} finally {
			closeChannelQuietly(probe);
		}

		log(Level.INFO, "Queue '" + queue + "' not found in virtual host '" + config.getVirtualHost()
				+ "', creating it (type=" + config.getQueueType().getValue() + ", durable=" + config.isQueueDurable()
				+ ", exclusive=" + config.isQueueExclusive() + ", autoDelete=" + config.isQueueAutoDelete() + ")");
		Map<String, Object> args = new HashMap<>();
		args.put("x-queue-type", config.getQueueType().getValue());
		Channel declare = RabbitMQHelpers.createChannel(conn);
		try {
			declare.queueDeclare(queue, config.isQueueDurable(), config.isQueueExclusive(),
					config.isQueueAutoDelete(), args);
		} catch (IOException e) {
			throw new ConnectorException("Cannot create queue '" + queue + "' in virtual host '"
					+ config.getVirtualHost() + "': " + rootMessage(e), e);
		} finally {
			closeChannelQuietly(declare);
		}
	}

	/** True when the broker answered 404 NOT_FOUND (the queue does not exist). */
	private static boolean isNotFound(Throwable e) {
		for (Throwable t = e; t != null; t = t.getCause()) {
			if (t instanceof ShutdownSignalException) {
				Object reason = ((ShutdownSignalException) t).getReason();
				if (reason instanceof AMQP.Channel.Close
						&& ((AMQP.Channel.Close) reason).getReplyCode() == AMQP.NOT_FOUND) {
					return true;
				}
			}
		}
		return false;
	}

	// =====================================================================
	// Reconnecting (shutdown listener)
	// =====================================================================

	/**
	 * Shutdown listener for the connection and channel. A close started by this class is
	 * ignored; any other close drops the current connection and schedules reconnects.
	 */
	private void onShutdown(long gen, String what, ShutdownSignalException cause) {
		if (cause.isInitiatedByApplication()) return;
		connectionLost(gen, what + ": " + cause.getMessage());
	}

	private void connectionLost(long gen, String reason) {
		Connection old;
		synchronized (lock) {
			if (!started || gen != generation) return; // already handled, or stopping
			generation++;
			old = connection;
			connection = null;
			channel = null;
			activeConsumerTag = null;
			failedAttempts = 0;
			log(Level.WARNING, "Lost connection to " + config.describeBroker() + " (" + reason
					+ "). Reconnecting in " + RECONNECT_STEP_SECONDS + "s.");
			// Abort on the executor thread: aborting from inside the client's own
			// shutdown callback can block it.
			reconnectExecutor.execute(() -> { if (old != null) old.abort(0); });
			scheduleReconnectLocked();
		}
	}

	/** Delay before attempt n (1-based): 5s, 10s, ... capped at 60s. */
	static long reconnectDelaySeconds(int attempt) {
		return Math.min(RECONNECT_STEP_SECONDS * attempt, RECONNECT_MAX_SECONDS);
	}

	private void scheduleReconnectLocked() {
		if (!started || reconnectExecutor == null) return;
		cancelPendingReconnectLocked();
		long delay = reconnectDelaySeconds(failedAttempts + 1);
		pendingReconnect = reconnectExecutor.schedule(this::reconnectAttempt, delay, TimeUnit.SECONDS);
	}

	private void reconnectAttempt() {
		synchronized (lock) {
			pendingReconnect = null;
			if (!started || connection != null) return;
		}
		try {
			connect();
		} catch (ConnectorException e) {
			synchronized (lock) {
				failedAttempts++;
				log(Level.WARNING, "Reconnect attempt " + failedAttempts + " failed"
						+ ": " + e.getMessage() + ". Next attempt in "
						+ reconnectDelaySeconds(failedAttempts + 1) + "s.");
				scheduleReconnectLocked();
			}
		}
	}

	private void cancelPendingReconnectLocked() {
		if (pendingReconnect != null) {
			pendingReconnect.cancel(false);
			pendingReconnect = null;
		}
	}

	// =====================================================================
	// Consuming
	// =====================================================================

	private final class QueueConsumer extends DefaultConsumer {
		private final long gen;

		QueueConsumer(Channel channel, long gen) {
			super(channel);
			this.gen = gen;
		}

		@Override
		public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties,
				byte[] body) throws IOException {
			long deliveryTag = envelope.getDeliveryTag();
			boolean manualAck = config.getAckMode() == AckMode.MANUAL;
			try {
				getCallback().processInboundData(body, toProperties(consumerTag, envelope, properties));
			} catch (RuntimeException e) {
				log(Level.SEVERE, "Message flow failed for delivery " + deliveryTag + ": " + e);
				if (manualAck) {
					// Requeue only the first time, so a message that always fails cannot loop forever.
					boolean requeue = !envelope.isRedeliver();
					getChannel().basicNack(deliveryTag, false, requeue);
				}
				return;
			}
			if (manualAck) getChannel().basicAck(deliveryTag, false);
		}

		/** The broker cancelled the consumer, for example because the queue was deleted. */
		@Override
		public void handleCancel(String consumerTag) {
			connectionLost(gen, "consumer " + consumerTag + " cancelled by the broker (queue deleted?)");
		}
	}

	/** Message metadata for the flow. Values are strings; missing values are left out. */
	static Properties toProperties(String consumerTag, Envelope env, AMQP.BasicProperties p) {
		Properties out = new Properties();
		put(out, "consumerTag", consumerTag);
		put(out, "deliveryTag", env.getDeliveryTag());
		put(out, "redelivered", env.isRedeliver());
		put(out, "exchange", env.getExchange());
		put(out, "routingKey", env.getRoutingKey());
		if (p != null) {
			put(out, "contentType", p.getContentType());
			put(out, "contentEncoding", p.getContentEncoding());
			put(out, "deliveryMode", p.getDeliveryMode());
			put(out, "priority", p.getPriority());
			put(out, "correlationId", p.getCorrelationId());
			put(out, "replyTo", p.getReplyTo());
			put(out, "expiration", p.getExpiration());
			put(out, "messageId", p.getMessageId());
			put(out, "timestamp", p.getTimestamp() == null ? null : p.getTimestamp().getTime());
			put(out, "type", p.getType());
			put(out, "userId", p.getUserId());
			put(out, "appId", p.getAppId());
			if (p.getHeaders() != null) {
				for (Map.Entry<String, Object> h : p.getHeaders().entrySet()) {
					put(out, "header." + h.getKey(), h.getValue());
				}
			}
		}
		return out;
	}

	private static void put(Properties props, String key, Object value) {
		if (value != null) props.setProperty(key, String.valueOf(value));
	}

	// =====================================================================
	// Small helpers
	// =====================================================================

	private void closeChannelQuietly(Channel ch) {
		if (ch == null) return;
		try {
			if (ch.isOpen()) ch.close();
		} catch (Exception e) {
			log(Level.FINE, "Closing channel failed: " + e);
		}
	}

	private static String rootMessage(Throwable t) {
		Throwable root = t;
		while (root.getCause() != null && root.getCause() != root) root = root.getCause();
		return root.getMessage() != null ? root.getMessage() : root.toString();
	}

	private void log(Level level, String message) {
		Logger logger = getLogger();
		if (logger != null) logger.log(level, message);
	}
}
