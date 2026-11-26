//
// owfs<->mqtt gateway/mapper/translator
// mqtt interface header
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#pragma once
#include <mosquittopp.h>


class MQTTDataHandler {
public:
	MQTTDataHandler();
	virtual ~MQTTDataHandler();

	virtual void HandleMQTTData(const char *topic, const char *data) = 0;
};


//
// MQTTClient calls the callbacks from its own thread rather than from the threads which publish and subscribe
//
class MQTTCallbackInterface {
public:
    virtual ~MQTTCallbackInterface();

    virtual void OnConnect(int rc) {};
    virtual void OnDisconnect(int rc) {};
    virtual void OnPublish(int mid) {};
    virtual void OnSubscribe(int mid, int qos_count, const int *granted_qos) {};
    virtual void OnUnsubscribe(int mid) {};
    virtual void OnMessage(const struct mosquitto_message *message) {};
    virtual void OnError() {};
};


class MQTTConnector {
public:
	MQTTConnector(const string &host, int port, int keepalive);
    virtual ~MQTTConnector();
    virtual int Connect(MQTTCallbackInterface *handler);
    virtual void Disconnect() = 0;
    // MOSQ_ERR_SUCCESS if the packet is sent or queued to be sent, otherwise libmosquitto error code
    // (MOSQ_ERR_NO_CONN while there is no connection: the packet is dropped, the caller has to repeat it)
    virtual int Publish(int *mid, const string& topic, const string& payload, int qos = 0, bool retain = false) = 0;
    virtual int Subscribe(int *mid, const string& sub, int qos = 0) = 0;
    virtual int Unsubscribe(int *mid, const string& sub) = 0;

protected:
    string m_host;
    int m_port;
    int m_keepAlive;
    MQTTCallbackInterface *m_handler;
};

