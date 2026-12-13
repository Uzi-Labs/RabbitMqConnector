package com.uzi.labs.connector.rabbitmq;

import com.ibm.connectors.AbstractConnectorFactory;
import com.ibm.connectors.ConnectorException;
import com.ibm.connectors.InputConnector;
import com.ibm.connectors.OutputConnector;
import com.ibm.connectors.RequestConnector;

public class RabbitMqConnectorFactory extends AbstractConnectorFactory {

	public RabbitMqConnectorFactory() {
		super();
	}

	@Override
	public InputConnector createInputConnector(String arg0) throws ConnectorException {
		return new RabbitMqInputConnector();
	}

	@Override
	public OutputConnector createOutputConnector(String arg0) throws ConnectorException {
		// TODO Auto-generated method stub
		return null;
	}

	@Override
	public RequestConnector createRequestConnector(String arg0) throws ConnectorException {
		// TODO Auto-generated method stub
		return null;
	}

	@Override
	public String getInfo() {
		// TODO Auto-generated method stub
		return "Rabbit Mq Connector";
	}

}
