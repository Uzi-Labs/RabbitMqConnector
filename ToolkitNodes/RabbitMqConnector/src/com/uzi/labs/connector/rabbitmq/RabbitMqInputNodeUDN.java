package com.uzi.labs.connector.rabbitmq;

import com.ibm.broker.config.appdev.InputTerminal;
import com.ibm.broker.config.appdev.Node;
import com.ibm.broker.config.appdev.NodeProperty;
import com.ibm.broker.config.appdev.OutputTerminal;

/*** 
 * <p>  <I>RabbitMqInputNodeUDN</I> instance</p>
 * <p></p>
 */
public class RabbitMqInputNodeUDN extends Node {

	private static final long serialVersionUID = 1L;

	// Node constants
	protected final static String NODE_TYPE_NAME = "com/uzi/labs/connector/rabbitmq/EventInputNode";
	protected final static String NODE_GRAPHIC_16 = "platform:/plugin/RabbitMqConnector/icons/full/obj16/com/uzi/labs/connector/rabbitmq/ComIbmEventInput.gif";
	protected final static String NODE_GRAPHIC_32 = "platform:/plugin/RabbitMqConnector/icons/full/obj30/com/uzi/labs/connector/rabbitmq/ComIbmEventInput.gif";

	protected final static String PROPERTY_CONNECTORNAME = "connectorName";
	protected final static String PROPERTY_PROPERTY1 = "Property1";

	protected NodeProperty[] getNodeProperties() {
		return new NodeProperty[] {
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_CONNECTORNAME,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.STRING, "RabbitMqConnector","","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_PROPERTY1,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.STRING, null,"","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector")
		};
	}

	public RabbitMqInputNodeUDN() {
	}

	@Override
	public InputTerminal[] getInputTerminals() {
		return null;
	}

	public final OutputTerminal OUTPUT_TERMINAL_FAILURE = new OutputTerminal(this,"OutTerminal.failure");
	public final OutputTerminal OUTPUT_TERMINAL_OUT = new OutputTerminal(this,"OutTerminal.out");
	@Override
	public OutputTerminal[] getOutputTerminals() {
		return new OutputTerminal[] {
			OUTPUT_TERMINAL_FAILURE,
			OUTPUT_TERMINAL_OUT
		};
	}

	@Override
	public String getTypeName() {
		return NODE_TYPE_NAME;
	}

	protected String getGraphic16() {
		return NODE_GRAPHIC_16;
	}

	protected String getGraphic32() {
		return NODE_GRAPHIC_32;
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>RabbitMqConnector</I>" property
	 * 
	 * @param value String ; the value to set the property "<I>RabbitMqConnector</I>"
	 */
	public RabbitMqInputNodeUDN setConnectorName(String value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_CONNECTORNAME, value);
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> "<I>RabbitMqConnector</I>" property
	 * 
	 * @return String; the value of the property "<I>RabbitMqConnector</I>"
	 */
	public String getConnectorName() {
		return (String)getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_CONNECTORNAME);
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>Property1</I>" property
	 * 
	 * @param value String ; the value to set the property "<I>Property1</I>"
	 */
	public RabbitMqInputNodeUDN setProperty1(String value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_PROPERTY1, value);
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> "<I>Property1</I>" property
	 * 
	 * @return String; the value of the property "<I>Property1</I>"
	 */
	public String getProperty1() {
		return (String)getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_PROPERTY1);
	}

	public String getNodeName() {
		String retVal = super.getNodeName();
		if ((retVal==null) || retVal.equals(""))
			retVal = "RabbitMqInput";
		return retVal;
	};
}
