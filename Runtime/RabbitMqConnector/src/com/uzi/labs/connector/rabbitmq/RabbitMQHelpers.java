package com.uzi.labs.connector.rabbitmq;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.concurrent.TimeoutException;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import com.ibm.connectors.ConnectorException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultSaslConfig;
import com.uzi.labs.connector.rabbitmq.RabbitMqConnection.SaslMechanism;

/** Static helpers to open and check RabbitMQ connections and channels. */
public final class RabbitMQHelpers {

	private RabbitMQHelpers() { }

	/** True when the connection exists and is open. */
	public static boolean connectionStatus(Connection connection) {
		return connection != null && connection.isOpen();
	}

	/**
	 * Validates the configuration and opens a RabbitMQ connection with it.
	 *
	 * @throws ConnectorException if the configuration is invalid, TLS cannot be set up,
	 *         or the broker cannot be reached
	 */
	public static Connection createConnection(RabbitMqConnection config) throws ConnectorException {
		if (config == null) throw new ConnectorException("RabbitMqConnection configuration is null");
		config.validate();

		ConnectionFactory factory = new ConnectionFactory();
		factory.setHost(config.getHost());
		factory.setPort(config.getPort());
		factory.setVirtualHost(config.getVirtualHost());

		if (config.getSaslMechanism() == SaslMechanism.EXTERNAL) {
			factory.setSaslConfig(DefaultSaslConfig.EXTERNAL);
		} else {
			factory.setSaslConfig(DefaultSaslConfig.PLAIN);
			factory.setUsername(config.getUserId());
			factory.setPassword(config.getPassword());
		}

		if (config.isUseTls()) {
			factory.useSslProtocol(buildSslContext(config));
			if (config.isHostnameVerification()) factory.enableHostnameVerification();
		}

		factory.setRequestedHeartbeat(config.getRequestedHeartbeat());
		factory.setConnectionTimeout(config.getConnectionTimeout());
		factory.setAutomaticRecoveryEnabled(config.isAutomaticRecoveryEnabled());
		factory.setTopologyRecoveryEnabled(config.isTopologyRecoveryEnabled());
		factory.setNetworkRecoveryInterval(config.getNetworkRecoveryInterval());
		factory.setMaxInboundMessageBodySize(config.getMessageSize());

		try {
			return factory.newConnection(config.getConnectionName());
		} catch (IOException | TimeoutException e) {
			throw new ConnectorException("Cannot connect to " + config.describeBroker() + ": " + e.getMessage(), e);
		}
	}

	/**
	 * Opens a channel on the connection.
	 *
	 * @throws ConnectorException if the connection is closed, the broker refuses the channel,
	 *         or the connection's channel limit is reached
	 */
	public static Channel createChannel(Connection connection) throws ConnectorException {
		if (!connectionStatus(connection)) {
			throw new ConnectorException("Cannot create a channel: the connection is not open");
		}
		Channel channel;
		try {
			channel = connection.createChannel();
		} catch (IOException e) {
			throw new ConnectorException("Cannot create a channel: " + e.getMessage(), e);
		}
		if (channel == null) {
			throw new ConnectorException("Cannot create a channel: the connection's channel limit is reached");
		}
		return channel;
	}

	/** The environment variable's value, or {@code defaultValue} when it is unset or blank. */
	public static String envOrDefault(String name, String defaultValue) {
		String value = System.getenv(name);
		return value == null || value.trim().isEmpty() ? defaultValue : value;
	}

	/**
	 * TLS context from the configured keystore (client certificate, needed for EXTERNAL) and
	 * truststore. Without a truststore the JVM's default trusted certificates are used.
	 */
	private static SSLContext buildSslContext(RabbitMqConnection config) throws ConnectorException {
		try {
			KeyManagerFactory kmf = null;
			if (config.getClientKeystorePath() != null) {
				char[] pass = config.getClientKeystorePassword();
				KeyStore ks = loadKeyStore(config.getClientKeystorePath(), config.getClientKeystoreType().name(), pass);
				kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
				kmf.init(ks, pass);
			}

			TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
			if (config.getTruststorePath() != null) {
				tmf.init(loadKeyStore(config.getTruststorePath(), config.getTruststoreType().name(),
						config.getTruststorePassword()));
			} else {
				tmf.init((KeyStore) null); // JVM default truststore
			}

			SSLContext ctx = SSLContext.getInstance(config.getTlsProtocol());
			ctx.init(kmf == null ? null : kmf.getKeyManagers(), tmf.getTrustManagers(), null);
			return ctx;
		} catch (GeneralSecurityException | IOException e) {
			throw new ConnectorException("Cannot set up TLS: " + e.getMessage(), e);
		}
	}

	private static KeyStore loadKeyStore(String path, String type, char[] password)
			throws GeneralSecurityException, IOException {
		KeyStore ks = KeyStore.getInstance(type);
		try (InputStream in = new FileInputStream(path)) {
			ks.load(in, password);
		}
		return ks;
	}
}
