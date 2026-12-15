package com.uzi.labs.connector.rabbitmq;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.Locale;

import com.ibm.connectors.ConnectorException;
import com.rabbitmq.client.ConnectionFactory;

/**
 * Configuration needed to open a connection to RabbitMQ and consume from a queue.
 *
 * <p>Every setter takes a String (connector properties arrive as strings), converts it to
 * the field's type and throws a {@link ConnectorException} if the value cannot be converted.
 * Call {@link #validate()} once all values are set to check combinations of settings.</p>
 *
 * <p>Broker address, credentials and TLS settings are never node properties.
 * {@link #loadFromEnvironment()} reads them from environment variables.</p>
 * <p>Broker address, default when unset: {@value #ENV_HOST} (localhost), {@value #ENV_PORT}
 * (5672, or 5671 with TLS), {@value #ENV_VIRTUAL_HOST} (/).</p>
 * <p>Credentials and TLS are chosen by the SASL mechanism:</p>
 * <ul>
 *   <li>PLAIN: {@value #ENV_USERNAME} and {@value #ENV_PASSWORD} are required. TLS is optional:
 *       the TLS variables are read only when {@value #ENV_USE_TLS}=true.</li>
 *   <li>EXTERNAL: TLS is always on. {@value #ENV_CLIENT_KEYSTORE_PATH} and
 *       {@value #ENV_KEYSTORE_PASSWORD} are required; user ID and password are not read.</li>
 * </ul>
 * <p>Other TLS variables, default when unset: {@value #ENV_TLS_PROTOCOL} (TLSv1.2),
 * {@value #ENV_HOSTNAME_VERIFICATION} (true), {@value #ENV_CLIENT_KEYSTORE_TYPE} (PKCS12),
 * {@value #ENV_TRUSTSTORE_PATH} (none: JVM default truststore), {@value #ENV_TRUSTSTORE_TYPE}
 * (PKCS12), {@value #ENV_TRUSTSTORE_PASSWORD} (required when a truststore path is set).</p>
 */
public class RabbitMqConnection {

	// Broker address, read by loadFromEnvironment() (not node properties).
	public static final String ENV_HOST = "RABBITMQ_HOST";
	public static final String ENV_PORT = "RABBITMQ_PORT";
	public static final String ENV_VIRTUAL_HOST = "RABBITMQ_VIRTUAL_HOST";

	public static final String ENV_USERNAME = "RABBITMQ_USERNAME";
	public static final String ENV_PASSWORD = "RABBITMQ_PASSWORD";
	public static final String ENV_KEYSTORE_PASSWORD = "RABBITMQ_KEYSTORE_PASSWORD";
	public static final String ENV_TRUSTSTORE_PASSWORD = "RABBITMQ_TRUSTSTORE_PASSWORD";

	// TLS settings, read by loadFromEnvironment() (not node properties).
	public static final String ENV_USE_TLS = "RABBITMQ_USE_TLS";
	public static final String ENV_TLS_PROTOCOL = "RABBITMQ_TLS_PROTOCOL";
	public static final String ENV_HOSTNAME_VERIFICATION = "RABBITMQ_HOSTNAME_VERIFICATION";
	public static final String ENV_CLIENT_KEYSTORE_PATH = "RABBITMQ_CLIENT_KEYSTORE_PATH";
	public static final String ENV_CLIENT_KEYSTORE_TYPE = "RABBITMQ_CLIENT_KEYSTORE_TYPE";
	public static final String ENV_TRUSTSTORE_PATH = "RABBITMQ_TRUSTSTORE_PATH";
	public static final String ENV_TRUSTSTORE_TYPE = "RABBITMQ_TRUSTSTORE_TYPE";

	/** Bytes in one MB (MiB); messageSize is given in MB and stored in bytes. */
	private static final int BYTES_PER_MB = 1024 * 1024;
	/** RabbitMQ's hard limit for a message body (max_message_size), in MB. */
	public static final int MAX_MESSAGE_SIZE_MB = 512;
	/** Same default as the Java client, in MB. */
	public static final int DEFAULT_MESSAGE_SIZE_MB = 64;
	/** RabbitMQ's hard limit for a message body, in bytes (512 MB). */
	public static final int MAX_MESSAGE_SIZE_LIMIT = MAX_MESSAGE_SIZE_MB * BYTES_PER_MB;
	/** Default largest message body, in bytes (64 MB). */
	public static final int DEFAULT_MESSAGE_SIZE = DEFAULT_MESSAGE_SIZE_MB * BYTES_PER_MB;
	/** Milliseconds in one second; time settings are given in seconds and stored in ms. */
	private static final int MS_PER_SECOND = 1000;
	/** Largest connectionTimeout in seconds whose ms value still fits in an int (about 24.8 days). */
	public static final int MAX_CONNECTION_TIMEOUT_SECONDS = Integer.MAX_VALUE / MS_PER_SECOND;
	/** Largest networkRecoveryInterval in seconds whose ms value still fits in a long. */
	public static final long MAX_NETWORK_RECOVERY_INTERVAL_SECONDS = Long.MAX_VALUE / MS_PER_SECOND;
	/** basic.qos prefetch-count is an unsigned short. */
	public static final int MAX_PREFETCH_COUNT = 65535;
	/** AMQP short strings (queue names, consumer tags) are at most 255 bytes. */
	private static final int MAX_SHORT_STRING_BYTES = 255;

	public enum AckMode { AUTO, MANUAL }

	public enum SaslMechanism { PLAIN, EXTERNAL }

	public enum QueueType {
		CLASSIC("classic"), QUORUM("quorum"), STREAM("stream");

		private final String value;
		QueueType(String value) { this.value = value; }
		/** Value for the x-queue-type queue argument. */
		public String getValue() { return value; }
	}

	public enum KeyStoreType { PKCS12, JKS }

	// ---- Broker ----
	private String host = "localhost";
	private int port = ConnectionFactory.DEFAULT_AMQP_PORT;
	private boolean portSet = false;
	private String virtualHost = ConnectionFactory.DEFAULT_VHOST;
	private String connectionName = "ibm-ace-rabbitmq-input";

	// ---- Authentication ----
	private SaslMechanism saslMechanism = SaslMechanism.PLAIN;
	private String userId;
	private String password;

	// ---- TLS (required for EXTERNAL, optional for PLAIN) ----
	private boolean useTls = false;
	private String tlsProtocol = "TLSv1.2";
	private boolean hostnameVerification = false;
	private String clientKeystorePath;
	private KeyStoreType clientKeystoreType = KeyStoreType.PKCS12;
	private String clientKeystorePassword;
	private String truststorePath;
	private KeyStoreType truststoreType = KeyStoreType.PKCS12;
	private String truststorePassword;

	// ---- Connection behaviour ----
	private int requestedHeartbeat = ConnectionFactory.DEFAULT_HEARTBEAT;
	private int connectionTimeout = ConnectionFactory.DEFAULT_CONNECTION_TIMEOUT;
	private boolean automaticRecoveryEnabled = true;
	private boolean topologyRecoveryEnabled = true;
	private long networkRecoveryInterval = ConnectionFactory.DEFAULT_NETWORK_RECOVERY_INTERVAL;

	// ---- Queue / consumer ----
	private QueueType queueType = QueueType.CLASSIC;
	private String queueName;
	private boolean queueDurable = true;
	private boolean queueExclusive = false;
	private boolean queueAutoDelete = false;
	private String consumerTag = "";
	private AckMode ackMode = AckMode.MANUAL;
	private int prefetchCount = 1;
	private int messageSize = DEFAULT_MESSAGE_SIZE;

	public RabbitMqConnection() {
	}

	// =====================================================================
	// Credentials and TLS from the environment
	// =====================================================================

	/** A String setter of this class. */
	private interface StringSetter {
		void set(String value) throws ConnectorException;
	}

	/**
	 * Reads the broker address (host, port, virtual host; unset keeps the default), then
	 * credentials or TLS settings depending on the SASL mechanism, from environment variables.
	 * Call after the SASL mechanism is set.
	 *
	 * @throws ConnectorException naming the environment variable that is missing or invalid
	 */
	public void loadFromEnvironment() throws ConnectorException {
		userId = null;
		password = null;
		clientKeystorePassword = null;
		truststorePassword = null;

		applyEnv(ENV_HOST, this::setHost);
		applyEnv(ENV_PORT, this::setPort);
		applyEnv(ENV_VIRTUAL_HOST, this::setVirtualHost);

		applyEnv(ENV_USE_TLS, this::setUseTls);
		if (saslMechanism == SaslMechanism.PLAIN) {
			userId = requireEnv(ENV_USERNAME, "SASL PLAIN needs a user ID");
			password = requireEnv(ENV_PASSWORD, "SASL PLAIN needs a password");
			if (useTls) loadTlsFromEnvironment(false);
		} else {
			if (env(ENV_USE_TLS) != null && !useTls) {
				throw new ConnectorException("SASL EXTERNAL authenticates with a client certificate over TLS, but "
						+ ENV_USE_TLS + "=false. Remove it or set it to true.");
			}
			useTls = true;
			loadTlsFromEnvironment(true);
		}
	}

	private void loadTlsFromEnvironment(boolean clientCertificateRequired) throws ConnectorException {
		applyEnv(ENV_TLS_PROTOCOL, this::setTlsProtocol);
		applyEnv(ENV_HOSTNAME_VERIFICATION, this::setHostnameVerification);
		applyEnv(ENV_CLIENT_KEYSTORE_TYPE, this::setClientKeystoreType);
		applyEnv(ENV_TRUSTSTORE_TYPE, this::setTruststoreType);
		applyEnv(ENV_CLIENT_KEYSTORE_PATH, this::setClientKeystorePath);
		applyEnv(ENV_TRUSTSTORE_PATH, this::setTruststorePath);

		if (clientCertificateRequired && isEmpty(clientKeystorePath)) {
			throw new ConnectorException("SASL EXTERNAL needs a client certificate keystore: set environment variable "
					+ ENV_CLIENT_KEYSTORE_PATH);
		}
		if (!isEmpty(clientKeystorePath)) {
			requireReadableFile(clientKeystorePath, ENV_CLIENT_KEYSTORE_PATH);
			clientKeystorePassword = requireEnv(ENV_KEYSTORE_PASSWORD, "The client keystore needs its password");
		}
		if (!isEmpty(truststorePath)) {
			requireReadableFile(truststorePath, ENV_TRUSTSTORE_PATH);
			truststorePassword = requireEnv(ENV_TRUSTSTORE_PASSWORD, "The truststore needs its password");
		}
	}

	private static String env(String name) {
		return RabbitMQHelpers.envOrDefault(name, null);
	}

	private static String requireEnv(String name, String what) throws ConnectorException {
		String value = env(name);
		if (value == null) throw new ConnectorException(what + ": set environment variable " + name);
		return value;
	}

	/** Passes the variable's value to the setter when set; unset keeps the default. */
	private static void applyEnv(String name, StringSetter setter) throws ConnectorException {
		String value = env(name);
		if (value == null) return;
		try {
			setter.set(value);
		} catch (ConnectorException e) {
			throw new ConnectorException("Environment variable " + name + ": " + e.getMessage(), e);
		}
	}

	// =====================================================================
	// Validation of combinations
	// =====================================================================

	/**
	 * Checks that the settings work together. Individual values were already type-checked
	 * by the setters; this checks required values and combinations.
	 */
	public void validate() throws ConnectorException {
		require(!isEmpty(host), "host is required");
		require(!isEmpty(virtualHost), "virtualHost is required");
		require(!isEmpty(queueName), "queueName is required");

		// Authentication
		if (saslMechanism == SaslMechanism.PLAIN) {
			require(!isEmpty(userId), "SASL PLAIN needs a user ID: set environment variable " + ENV_USERNAME);
			require(!isEmpty(password), "SASL PLAIN needs a password: set environment variable " + ENV_PASSWORD);
		} else {
			require(useTls, "SASL EXTERNAL authenticates with a client certificate and needs TLS: set "
					+ ENV_USE_TLS + "=true");
			require(!isEmpty(clientKeystorePath),
					"SASL EXTERNAL needs a client certificate keystore: set environment variable " + ENV_CLIENT_KEYSTORE_PATH);
			require(!isEmpty(clientKeystorePassword),
					"SASL EXTERNAL needs the keystore password: set environment variable " + ENV_KEYSTORE_PASSWORD);
		}
		if (!isEmpty(clientKeystorePath)) {
			require(useTls, ENV_CLIENT_KEYSTORE_PATH + " is set but TLS is off");
			requireReadableFile(clientKeystorePath, ENV_CLIENT_KEYSTORE_PATH);
			require(!isEmpty(clientKeystorePassword),
					"The client keystore needs its password: set environment variable " + ENV_KEYSTORE_PASSWORD);
		}
		if (!isEmpty(truststorePath)) {
			require(useTls, ENV_TRUSTSTORE_PATH + " is set but TLS is off");
			requireReadableFile(truststorePath, ENV_TRUSTSTORE_PATH);
			require(!isEmpty(truststorePassword),
					"The truststore needs its password: set environment variable " + ENV_TRUSTSTORE_PASSWORD);
		}

		// Recovery
		require(!topologyRecoveryEnabled || automaticRecoveryEnabled,
				"topologyRecoveryEnabled=true needs automaticRecoveryEnabled=true");

		// Queue type rules enforced by the broker
		if (queueType != QueueType.CLASSIC) {
			require(queueDurable, queueType + " queues must be durable (queueDurable=true)");
			require(!queueExclusive, queueType + " queues cannot be exclusive (queueExclusive=false)");
			require(!queueAutoDelete, queueType + " queues cannot be auto-delete (queueAutoDelete=false)");
		}
		if (queueType == QueueType.STREAM) {
			require(ackMode == AckMode.MANUAL, "STREAM queues need ackMode=MANUAL");
			require(prefetchCount > 0, "STREAM queues need prefetchCount > 0");
		}
	}

	// =====================================================================
	// Setters: take strings, convert and check the type
	// =====================================================================

	public void setHost(String value) throws ConnectorException {
		host = requireText("host", value);
	}

	public void setPort(String value) throws ConnectorException {
		port = parseInt("port", value, 1, 65535);
		portSet = true;
	}

	public void setVirtualHost(String value) throws ConnectorException {
		virtualHost = requireText("virtualHost", value);
	}

	public void setConnectionName(String value) throws ConnectorException {
		connectionName = requireText("connectionName", value);
	}

	public void setSaslMechanism(String value) throws ConnectorException {
		saslMechanism = parseEnum("saslMechanism", value, SaslMechanism.class);
	}

	public void setUseTls(String value) throws ConnectorException {
		useTls = parseBoolean("useTls", value);
	}

	public void setTlsProtocol(String value) throws ConnectorException {
		String v = requireText("tlsProtocol", value);
		if (!"TLSv1.2".equals(v) && !"TLSv1.3".equals(v)) {
			throw new ConnectorException("tlsProtocol must be TLSv1.2 or TLSv1.3, got '" + v + "'");
		}
		tlsProtocol = v;
	}

	public void setHostnameVerification(String value) throws ConnectorException {
		hostnameVerification = parseBoolean("hostnameVerification", value);
	}

	public void setClientKeystorePath(String value) throws ConnectorException {
		clientKeystorePath = requireText("clientKeystorePath", value);
	}

	public void setClientKeystoreType(String value) throws ConnectorException {
		clientKeystoreType = parseEnum("clientKeystoreType", value, KeyStoreType.class);
	}

	public void setTruststorePath(String value) throws ConnectorException {
		truststorePath = requireText("truststorePath", value);
	}

	public void setTruststoreType(String value) throws ConnectorException {
		truststoreType = parseEnum("truststoreType", value, KeyStoreType.class);
	}

	/** Heartbeat timeout in seconds; 0 disables heartbeats. */
	public void setRequestedHeartbeat(String value) throws ConnectorException {
		requestedHeartbeat = parseInt("requestedHeartbeat", value, 0, 65535);
	}

	/**
	 * TCP connection timeout, given in seconds (e.g. "60"); 0 waits forever.
	 * Stored in milliseconds: 60 becomes 60 * 1000.
	 */
	public void setConnectionTimeout(String value) throws ConnectorException {
		int seconds = parseInt("connectionTimeout", value, 0, MAX_CONNECTION_TIMEOUT_SECONDS);
		connectionTimeout = seconds * MS_PER_SECOND;
	}

	public void setAutomaticRecoveryEnabled(String value) throws ConnectorException {
		automaticRecoveryEnabled = parseBoolean("automaticRecoveryEnabled", value);
	}

	public void setTopologyRecoveryEnabled(String value) throws ConnectorException {
		topologyRecoveryEnabled = parseBoolean("topologyRecoveryEnabled", value);
	}

	/**
	 * Wait between automatic recovery attempts, given in seconds (e.g. "5").
	 * Stored in milliseconds: 5 becomes 5 * 1000.
	 */
	public void setNetworkRecoveryInterval(String value) throws ConnectorException {
		long seconds = parseLong("networkRecoveryInterval", value, 1, MAX_NETWORK_RECOVERY_INTERVAL_SECONDS);
		networkRecoveryInterval = seconds * MS_PER_SECOND;
	}

	public void setQueueType(String value) throws ConnectorException {
		queueType = parseEnum("queueType", value, QueueType.class);
	}

	public void setQueueName(String value) throws ConnectorException {
		String v = requireText("queueName", value);
		requireShortString("queueName", v);
		if (v.startsWith("amq.")) {
			throw new ConnectorException("queueName cannot start with 'amq.' (reserved by RabbitMQ): " + v);
		}
		queueName = v;
	}

	public void setQueueDurable(String value) throws ConnectorException {
		queueDurable = parseBoolean("queueDurable", value);
	}

	public void setQueueExclusive(String value) throws ConnectorException {
		queueExclusive = parseBoolean("queueExclusive", value);
	}

	public void setQueueAutoDelete(String value) throws ConnectorException {
		queueAutoDelete = parseBoolean("queueAutoDelete", value);
	}

	/** Empty or missing lets the broker generate a tag. */
	public void setConsumerTag(String value) throws ConnectorException {
		String v = value == null ? "" : value.trim();
		requireShortString("consumerTag", v);
		consumerTag = v;
	}

	public void setAckMode(String value) throws ConnectorException {
		ackMode = parseEnum("ackMode", value, AckMode.class);
	}

	/** Unacknowledged messages the broker may send at once; 0 means no limit. */
	public void setPrefetchCount(String value) throws ConnectorException {
		prefetchCount = parseInt("prefetchCount", value, 0, MAX_PREFETCH_COUNT);
	}

	/**
	 * Largest message body accepted, given in MB (1 to 512), e.g. "64".
	 * Stored in bytes: 64 becomes 64 * 1024 * 1024.
	 */
	public void setMessageSize(String value) throws ConnectorException {
		int mb = parseInt("messageSize", value, 1, MAX_MESSAGE_SIZE_MB);
		messageSize = mb * BYTES_PER_MB;
	}

	// =====================================================================
	// Getters
	// =====================================================================

	public String getHost() { return host; }
	/** The port set, or 5671 with TLS / 5672 without when none was set. */
	public int getPort() {
		if (portSet) return port;
		return useTls ? ConnectionFactory.DEFAULT_AMQP_OVER_SSL_PORT : ConnectionFactory.DEFAULT_AMQP_PORT;
	}
	public String getVirtualHost() { return virtualHost; }
	public String getConnectionName() { return connectionName; }
	public SaslMechanism getSaslMechanism() { return saslMechanism; }
	public String getUserId() { return userId; }
	/** Package-private: only the helpers need it to build the connection. */
	String getPassword() { return password; }
	public boolean isUseTls() { return useTls; }
	public String getTlsProtocol() { return tlsProtocol; }
	public boolean isHostnameVerification() { return hostnameVerification; }
	public String getClientKeystorePath() { return clientKeystorePath; }
	public KeyStoreType getClientKeystoreType() { return clientKeystoreType; }
	char[] getClientKeystorePassword() { return toChars(clientKeystorePassword); }
	public String getTruststorePath() { return truststorePath; }
	public KeyStoreType getTruststoreType() { return truststoreType; }
	char[] getTruststorePassword() { return toChars(truststorePassword); }
	public int getRequestedHeartbeat() { return requestedHeartbeat; }
	/** TCP connection timeout, in milliseconds. */
	public int getConnectionTimeout() { return connectionTimeout; }
	public boolean isAutomaticRecoveryEnabled() { return automaticRecoveryEnabled; }
	public boolean isTopologyRecoveryEnabled() { return topologyRecoveryEnabled; }
	/** Wait between automatic recovery attempts, in milliseconds. */
	public long getNetworkRecoveryInterval() { return networkRecoveryInterval; }
	public QueueType getQueueType() { return queueType; }
	public String getQueueName() { return queueName; }
	public boolean isQueueDurable() { return queueDurable; }
	public boolean isQueueExclusive() { return queueExclusive; }
	public boolean isQueueAutoDelete() { return queueAutoDelete; }
	public String getConsumerTag() { return consumerTag; }
	public AckMode getAckMode() { return ackMode; }
	public int getPrefetchCount() { return prefetchCount; }
	/** Largest message body accepted, in bytes. */
	public int getMessageSize() { return messageSize; }

	/** Broker address for log messages; never contains credentials. */
	public String describeBroker() {
		return (useTls ? "amqps://" : "amqp://") + host + ":" + getPort() + virtualHost;
	}

	@Override
	public String toString() {
		return "RabbitMqConnection[" + describeBroker() + ", sasl=" + saslMechanism + ", queue=" + queueName
				+ ", queueType=" + queueType + ", ackMode=" + ackMode + ", prefetchCount=" + prefetchCount + "]";
	}

	// =====================================================================
	// Parsing / checking helpers
	// =====================================================================

	private static void require(boolean condition, String message) throws ConnectorException {
		if (!condition) throw new ConnectorException(message);
	}

	private static boolean isEmpty(String s) {
		return s == null || s.trim().isEmpty();
	}

	private static char[] toChars(String s) {
		return s == null ? null : s.toCharArray();
	}

	private static String requireText(String name, String value) throws ConnectorException {
		if (isEmpty(value)) throw new ConnectorException(name + " cannot be empty");
		return value.trim();
	}

	private static void requireShortString(String name, String value) throws ConnectorException {
		if (value.getBytes(StandardCharsets.UTF_8).length > MAX_SHORT_STRING_BYTES) {
			throw new ConnectorException(name + " is longer than " + MAX_SHORT_STRING_BYTES + " bytes");
		}
	}

	private static void requireReadableFile(String path, String name) throws ConnectorException {
		File f = new File(path);
		if (!f.isFile() || !f.canRead()) {
			throw new ConnectorException(name + " does not point to a readable file: " + path);
		}
	}

	private static int parseInt(String name, String value, int min, int max) throws ConnectorException {
		String v = requireText(name, value);
		int n;
		try {
			n = Integer.parseInt(v);
		} catch (NumberFormatException e) {
			throw new ConnectorException(name + " must be a whole number, got '" + v + "'", e);
		}
		if (n < min || n > max) {
			throw new ConnectorException(name + " must be between " + min + " and " + max + ", got " + n);
		}
		return n;
	}

	private static long parseLong(String name, String value, long min, long max) throws ConnectorException {
		String v = requireText(name, value);
		long n;
		try {
			n = Long.parseLong(v);
		} catch (NumberFormatException e) {
			throw new ConnectorException(name + " must be a whole number, got '" + v + "'", e);
		}
		if (n < min || n > max) {
			throw new ConnectorException(name + " must be between " + min + " and " + max + ", got " + n);
		}
		return n;
	}

	/** Accepts only "true" or "false" (any case); Boolean.parseBoolean would turn typos into false. */
	private static boolean parseBoolean(String name, String value) throws ConnectorException {
		String v = requireText(name, value);
		if ("true".equalsIgnoreCase(v)) return true;
		if ("false".equalsIgnoreCase(v)) return false;
		throw new ConnectorException(name + " must be true or false, got '" + v + "'");
	}

	private static <E extends Enum<E>> E parseEnum(String name, String value, Class<E> type) throws ConnectorException {
		String v = requireText(name, value);
		try {
			return Enum.valueOf(type, v.toUpperCase(Locale.ROOT));
		} catch (IllegalArgumentException e) {
			StringBuilder allowed = new StringBuilder();
			for (E c : type.getEnumConstants()) {
				if (allowed.length() > 0) allowed.append(", ");
				allowed.append(c.name());
			}
			throw new ConnectorException(name + " must be one of " + allowed + ", got '" + v + "'", e);
		}
	}
}
