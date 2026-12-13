package com.uzi.labs.connector.rabbitmq;

import com.ibm.broker.config.appdev.InputTerminal;
import com.ibm.broker.config.appdev.Node;
import com.ibm.broker.config.appdev.NodeProperty;
import com.ibm.broker.config.appdev.OutputTerminal;

/*** 
 * <p>  <I>ComIbmEventInputNodeUDN</I> instance</p>
 * <p></p>
 */
public class ComIbmEventInputNodeUDN extends Node {

	private static final long serialVersionUID = 1L;

	// Node constants
	protected final static String NODE_TYPE_NAME = "com/uzi/labs/connector/rabbitmq/EventInputNode";
	protected final static String NODE_GRAPHIC_16 = "platform:/plugin/RabbitMqConnector/icons/full/obj16/com/uzi/labs/connector/rabbitmq/ComIbmEventInput.gif";
	protected final static String NODE_GRAPHIC_32 = "platform:/plugin/RabbitMqConnector/icons/full/obj30/com/uzi/labs/connector/rabbitmq/ComIbmEventInput.gif";

	protected final static String PROPERTY_CONNECTORNAME = "connectorName";

	protected NodeProperty[] getNodeProperties() {
		return new NodeProperty[] {
			new NodeProperty(ComIbmEventInputNodeUDN.PROPERTY_CONNECTORNAME,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.STRING, "RabbitMqConnector","","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector")
		};
	}

	public ComIbmEventInputNodeUDN() {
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
	 * Set the <I>ComIbmEventInputNodeUDN</I> "<I>RabbitMqConnector</I>" property
	 * 
	 * @param value String ; the value to set the property "<I>RabbitMqConnector</I>"
	 */
	public ComIbmEventInputNodeUDN setConnectorName(String value) {
		setProperty(ComIbmEventInputNodeUDN.PROPERTY_CONNECTORNAME, value);
		return this;
	}

	/**
	 * Get the <I>ComIbmEventInputNodeUDN</I> "<I>RabbitMqConnector</I>" property
	 * 
	 * @return String; the value of the property "<I>RabbitMqConnector</I>"
	 */
	public String getConnectorName() {
		return (String)getPropertyValue(ComIbmEventInputNodeUDN.PROPERTY_CONNECTORNAME);
	}

	public String getNodeName() {
		String retVal = super.getNodeName();
		if ((retVal==null) || retVal.equals(""))
			retVal = "ComIbmEventInput";
		return retVal;
	};
}
