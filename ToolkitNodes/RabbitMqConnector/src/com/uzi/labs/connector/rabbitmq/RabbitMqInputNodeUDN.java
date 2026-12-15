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
	protected final static String PROPERTY_QUEUENAME = "queueName";
	protected final static String PROPERTY_QUEUETYPE = "queueType";
	protected final static String PROPERTY_QUEUEDURABLE = "queueDurable";
	protected final static String PROPERTY_QUEUEEXCLUSIVE = "queueExclusive";
	protected final static String PROPERTY_QUEUEAUTODELETE = "queueAutoDelete";
	protected final static String PROPERTY_CONSUMERTAG = "consumerTag";
	protected final static String PROPERTY_SASLMECHANISM = "saslMechanism";
	protected final static String PROPERTY_CONNECTIONNAME = "connectionName";
	protected final static String PROPERTY_REQUESTEDHEARTBEAT = "requestedHeartbeat";
	protected final static String PROPERTY_CONNECTIONTIMEOUT = "connectionTimeout";
	protected final static String PROPERTY_ACKMODE = "ackMode";
	protected final static String PROPERTY_PREFETCHCOUNT = "prefetchCount";
	protected final static String PROPERTY_MESSAGESIZE = "messageSize";


	/**
	 * <I>ENUM_RABBITMQINPUT_ACKMODE</I>
	 * <pre>
	 * ENUM_RABBITMQINPUT_ACKMODE.AUTO = AUTO
	 * ENUM_RABBITMQINPUT_ACKMODE.MANUAL = MANUAL
	 * </pre>
	 */
	public static class ENUM_RABBITMQINPUT_ACKMODE {
		private String value;

		public static final ENUM_RABBITMQINPUT_ACKMODE AUTO = new ENUM_RABBITMQINPUT_ACKMODE("AUTO");
		public static final ENUM_RABBITMQINPUT_ACKMODE MANUAL = new ENUM_RABBITMQINPUT_ACKMODE("MANUAL");

		protected ENUM_RABBITMQINPUT_ACKMODE(String value) {
			this.value = value;
		}
		public String toString() {
			return value;
		}

		protected static ENUM_RABBITMQINPUT_ACKMODE getEnumFromString(String enumValue) {
			ENUM_RABBITMQINPUT_ACKMODE enumConst = ENUM_RABBITMQINPUT_ACKMODE.AUTO;
			if (ENUM_RABBITMQINPUT_ACKMODE.MANUAL.value.equals(enumValue)) enumConst = ENUM_RABBITMQINPUT_ACKMODE.MANUAL;
			return enumConst;
		}

		public static String[] values = new String[]{ "AUTO", "MANUAL" };

	}

	/**
	 * <I>ENUM_RABBITMQINPUT_SASLMECHANISM</I>
	 * <pre>
	 * ENUM_RABBITMQINPUT_SASLMECHANISM.PLAIN = PLAIN
	 * ENUM_RABBITMQINPUT_SASLMECHANISM.EXTERNAL = EXTERNAL
	 * </pre>
	 */
	public static class ENUM_RABBITMQINPUT_SASLMECHANISM {
		private String value;

		public static final ENUM_RABBITMQINPUT_SASLMECHANISM PLAIN = new ENUM_RABBITMQINPUT_SASLMECHANISM("PLAIN");
		public static final ENUM_RABBITMQINPUT_SASLMECHANISM EXTERNAL = new ENUM_RABBITMQINPUT_SASLMECHANISM("EXTERNAL");

		protected ENUM_RABBITMQINPUT_SASLMECHANISM(String value) {
			this.value = value;
		}
		public String toString() {
			return value;
		}

		protected static ENUM_RABBITMQINPUT_SASLMECHANISM getEnumFromString(String enumValue) {
			ENUM_RABBITMQINPUT_SASLMECHANISM enumConst = ENUM_RABBITMQINPUT_SASLMECHANISM.PLAIN;
			if (ENUM_RABBITMQINPUT_SASLMECHANISM.EXTERNAL.value.equals(enumValue)) enumConst = ENUM_RABBITMQINPUT_SASLMECHANISM.EXTERNAL;
			return enumConst;
		}

		public static String[] values = new String[]{ "PLAIN", "EXTERNAL" };

	}

	/**
	 * <I>ENUM_RABBITMQINPUT_QUEUETYPE</I>
	 * <pre>
	 * ENUM_RABBITMQINPUT_QUEUETYPE.CLASSIC = CLASSIC
	 * ENUM_RABBITMQINPUT_QUEUETYPE.QUORUM = QUORUM
	 * ENUM_RABBITMQINPUT_QUEUETYPE.STREAM = STREAM
	 * </pre>
	 */
	public static class ENUM_RABBITMQINPUT_QUEUETYPE {
		private String value;

		public static final ENUM_RABBITMQINPUT_QUEUETYPE CLASSIC = new ENUM_RABBITMQINPUT_QUEUETYPE("CLASSIC");
		public static final ENUM_RABBITMQINPUT_QUEUETYPE QUORUM = new ENUM_RABBITMQINPUT_QUEUETYPE("QUORUM");
		public static final ENUM_RABBITMQINPUT_QUEUETYPE STREAM = new ENUM_RABBITMQINPUT_QUEUETYPE("STREAM");

		protected ENUM_RABBITMQINPUT_QUEUETYPE(String value) {
			this.value = value;
		}
		public String toString() {
			return value;
		}

		protected static ENUM_RABBITMQINPUT_QUEUETYPE getEnumFromString(String enumValue) {
			ENUM_RABBITMQINPUT_QUEUETYPE enumConst = ENUM_RABBITMQINPUT_QUEUETYPE.CLASSIC;
			if (ENUM_RABBITMQINPUT_QUEUETYPE.QUORUM.value.equals(enumValue)) enumConst = ENUM_RABBITMQINPUT_QUEUETYPE.QUORUM;
			if (ENUM_RABBITMQINPUT_QUEUETYPE.STREAM.value.equals(enumValue)) enumConst = ENUM_RABBITMQINPUT_QUEUETYPE.STREAM;
			return enumConst;
		}

		public static String[] values = new String[]{ "CLASSIC", "QUORUM", "STREAM" };

	}
	protected NodeProperty[] getNodeProperties() {
		return new NodeProperty[] {
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_CONNECTORNAME,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.STRING, "RabbitMqConnector","","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_QUEUENAME,		NodeProperty.Usage.MANDATORY,	false,	NodeProperty.Type.STRING, null,"","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_QUEUETYPE,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.ENUMERATION, "CLASSIC", ENUM_RABBITMQINPUT_QUEUETYPE.class,"","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_QUEUEDURABLE,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.BOOLEAN, "true","","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_QUEUEEXCLUSIVE,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.BOOLEAN, "false","","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_QUEUEAUTODELETE,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.BOOLEAN, "false","","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_CONSUMERTAG,		NodeProperty.Usage.MANDATORY,	false,	NodeProperty.Type.STRING, null,"","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_SASLMECHANISM,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.ENUMERATION, "PLAIN", ENUM_RABBITMQINPUT_SASLMECHANISM.class,"","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_CONNECTIONNAME,		NodeProperty.Usage.MANDATORY,	false,	NodeProperty.Type.STRING, null,"","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_REQUESTEDHEARTBEAT,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.INTEGER, "60","","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_CONNECTIONTIMEOUT,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.INTEGER, "60","","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_ACKMODE,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.ENUMERATION, "AUTO", ENUM_RABBITMQINPUT_ACKMODE.class,"","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_PREFETCHCOUNT,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.INTEGER, "1","","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector"),
			new NodeProperty(RabbitMqInputNodeUDN.PROPERTY_MESSAGESIZE,		NodeProperty.Usage.OPTIONAL,	false,	NodeProperty.Type.INTEGER, "64","","",	"com/uzi/labs/connector/rabbitmq/ComIbmEventInput",	"RabbitMqConnector")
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
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>Queue Name</I>" property
	 * 
	 * @param value String ; the value to set the property "<I>Queue Name</I>"
	 */
	public RabbitMqInputNodeUDN setQueueName(String value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_QUEUENAME, value);
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> "<I>Queue Name</I>" property
	 * 
	 * @return String; the value of the property "<I>Queue Name</I>"
	 */
	public String getQueueName() {
		return (String)getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_QUEUENAME);
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>Queue Type</I>" property
	 * 
	 * @param value ENUM_RABBITMQINPUT_QUEUETYPE ; the value to set the property "<I>Queue Type</I>"
	 */
	public RabbitMqInputNodeUDN setQueueType(ENUM_RABBITMQINPUT_QUEUETYPE value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_QUEUETYPE, value.toString());
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> "<I>Queue Type</I>" property
	 * 
	 * @return ENUM_RABBITMQINPUT_QUEUETYPE; the value of the property "<I>Queue Type</I>"
	 */
	public ENUM_RABBITMQINPUT_QUEUETYPE getQueueType() {
		ENUM_RABBITMQINPUT_QUEUETYPE value = ENUM_RABBITMQINPUT_QUEUETYPE.getEnumFromString((String)getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_QUEUETYPE));
		return value;
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>Queue Durable</I>" property
	 * 
	 * @param value boolean ; the value to set the property "<I>Queue Durable</I>"
	 */
	public RabbitMqInputNodeUDN setQueueDurable(boolean value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_QUEUEDURABLE, String.valueOf(value));
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> "<I>Queue Durable</I>" property
	 * 
	 * @return boolean; the value of the property "<I>Queue Durable</I>"
	 */
	public boolean getQueueDurable(){
	if (getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_QUEUEDURABLE).equals("true")){
		return true;
	} else {
		return false;
		}
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>Queue Exclusive</I>" property
	 * 
	 * @param value boolean ; the value to set the property "<I>Queue Exclusive</I>"
	 */
	public RabbitMqInputNodeUDN setQueueExclusive(boolean value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_QUEUEEXCLUSIVE, String.valueOf(value));
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> "<I>Queue Exclusive</I>" property
	 * 
	 * @return boolean; the value of the property "<I>Queue Exclusive</I>"
	 */
	public boolean getQueueExclusive(){
	if (getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_QUEUEEXCLUSIVE).equals("true")){
		return true;
	} else {
		return false;
		}
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>Queue Auto Delete</I>" property
	 * 
	 * @param value boolean ; the value to set the property "<I>Queue Auto Delete</I>"
	 */
	public RabbitMqInputNodeUDN setQueueAutoDelete(boolean value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_QUEUEAUTODELETE, String.valueOf(value));
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> "<I>Queue Auto Delete</I>" property
	 * 
	 * @return boolean; the value of the property "<I>Queue Auto Delete</I>"
	 */
	public boolean getQueueAutoDelete(){
	if (getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_QUEUEAUTODELETE).equals("true")){
		return true;
	} else {
		return false;
		}
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>Consumer Tag</I>" property
	 * 
	 * @param value String ; the value to set the property "<I>Consumer Tag</I>"
	 */
	public RabbitMqInputNodeUDN setConsumerTag(String value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_CONSUMERTAG, value);
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> "<I>Consumer Tag</I>" property
	 * 
	 * @return String; the value of the property "<I>Consumer Tag</I>"
	 */
	public String getConsumerTag() {
		return (String)getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_CONSUMERTAG);
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>SASL lMechanism</I>" property
	 * 
	 * @param value ENUM_RABBITMQINPUT_SASLMECHANISM ; the value to set the property "<I>SASL lMechanism</I>"
	 */
	public RabbitMqInputNodeUDN setSaslMechanism(ENUM_RABBITMQINPUT_SASLMECHANISM value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_SASLMECHANISM, value.toString());
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> "<I>SASL lMechanism</I>" property
	 * 
	 * @return ENUM_RABBITMQINPUT_SASLMECHANISM; the value of the property "<I>SASL lMechanism</I>"
	 */
	public ENUM_RABBITMQINPUT_SASLMECHANISM getSaslMechanism() {
		ENUM_RABBITMQINPUT_SASLMECHANISM value = ENUM_RABBITMQINPUT_SASLMECHANISM.getEnumFromString((String)getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_SASLMECHANISM));
		return value;
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>Connection Name</I>" property
	 * 
	 * @param value String ; the value to set the property "<I>Connection Name</I>"
	 */
	public RabbitMqInputNodeUDN setConnectionName(String value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_CONNECTIONNAME, value);
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> "<I>Connection Name</I>" property
	 * 
	 * @return String; the value of the property "<I>Connection Name</I>"
	 */
	public String getConnectionName() {
		return (String)getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_CONNECTIONNAME);
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>Requested Heartbeat</I>" property
	 * 
	 * @param value int ; the value to set the property "<I>Requested Heartbeat</I>"
	 */
	public RabbitMqInputNodeUDN setRequestedHeartbeat(int value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_REQUESTEDHEARTBEAT, Integer.toString(value));
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> <I>Requested Heartbeat</I> property
	 * 
	 * @return int; the value of the property "<I>Requested Heartbeat</I>"
	 */
	public int getRequestedHeartbeat() {
		String value = (String)getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_REQUESTEDHEARTBEAT);
		return Integer.valueOf(value).intValue();
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>Connection Timeout</I>" property
	 * 
	 * @param value int ; the value to set the property "<I>Connection Timeout</I>"
	 */
	public RabbitMqInputNodeUDN setConnectionTimeout(int value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_CONNECTIONTIMEOUT, Integer.toString(value));
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> <I>Connection Timeout</I> property
	 * 
	 * @return int; the value of the property "<I>Connection Timeout</I>"
	 */
	public int getConnectionTimeout() {
		String value = (String)getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_CONNECTIONTIMEOUT);
		return Integer.valueOf(value).intValue();
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>Ack Mode</I>" property
	 * 
	 * @param value ENUM_RABBITMQINPUT_ACKMODE ; the value to set the property "<I>Ack Mode</I>"
	 */
	public RabbitMqInputNodeUDN setAckMode(ENUM_RABBITMQINPUT_ACKMODE value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_ACKMODE, value.toString());
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> "<I>Ack Mode</I>" property
	 * 
	 * @return ENUM_RABBITMQINPUT_ACKMODE; the value of the property "<I>Ack Mode</I>"
	 */
	public ENUM_RABBITMQINPUT_ACKMODE getAckMode() {
		ENUM_RABBITMQINPUT_ACKMODE value = ENUM_RABBITMQINPUT_ACKMODE.getEnumFromString((String)getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_ACKMODE));
		return value;
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>Messages Prefetch Count</I>" property
	 * 
	 * @param value int ; the value to set the property "<I>Messages Prefetch Count</I>"
	 */
	public RabbitMqInputNodeUDN setPrefetchCount(int value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_PREFETCHCOUNT, Integer.toString(value));
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> <I>Messages Prefetch Count</I> property
	 * 
	 * @return int; the value of the property "<I>Messages Prefetch Count</I>"
	 */
	public int getPrefetchCount() {
		String value = (String)getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_PREFETCHCOUNT);
		return Integer.valueOf(value).intValue();
	}

	/**
	 * Set the <I>RabbitMqInputNodeUDN</I> "<I>Message Size</I>" property
	 * 
	 * @param value int ; the value to set the property "<I>Message Size</I>"
	 */
	public RabbitMqInputNodeUDN setMessageSize(int value) {
		setProperty(RabbitMqInputNodeUDN.PROPERTY_MESSAGESIZE, Integer.toString(value));
		return this;
	}

	/**
	 * Get the <I>RabbitMqInputNodeUDN</I> <I>Message Size</I> property
	 * 
	 * @return int; the value of the property "<I>Message Size</I>"
	 */
	public int getMessageSize() {
		String value = (String)getPropertyValue(RabbitMqInputNodeUDN.PROPERTY_MESSAGESIZE);
		return Integer.valueOf(value).intValue();
	}

	public String getNodeName() {
		String retVal = super.getNodeName();
		if ((retVal==null) || retVal.equals(""))
			retVal = "Rabbit Mq Input";
		return retVal;
	};
}
