package com.uzi.labs.connector.rabbitmq;

import java.util.Properties;

import com.ibm.connectors.AbstractInputConnector;
import com.ibm.connectors.ConnectorException;

public class RabbitMqInputConnector extends AbstractInputConnector {

	boolean status;
	
	public RabbitMqInputConnector() {

	}

	@Override
	public boolean isStarted() {
		return status;
	}

	@Override
	public void start() throws ConnectorException {
		status = true;
		byte[] data = "This is a message".getBytes();
		Properties props = new Properties();
		getCallback().processInboundData(data, props);
	}

	@Override
	public void stop() throws ConnectorException {
		status = false;
	}
	
	@Override
	public void terminate() throws ConnectorException {
		super.terminate();
	}
}
