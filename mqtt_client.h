//
// owfs<->mqtt gateway/mapper/translator
// mqtt client header
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#pragma once
#include <atomic>
#include <mutex>
#include <condition_variable>
#include <thread>
#include <set>
#include <functional>
#include "mqtt_iface.h"

// CONNACK codes of a connection refused because of the credentials: "bad user name or password" and "not authorized"
// (a broker may answer a wrong password with either of them: mosquitto uses the latter)
#define MQTT_CONNACK_BAD_CREDENTIALS 4
#define MQTT_CONNACK_NOT_AUTHORIZED 5

// results of MQTTClient::Connect() besides 1 (the connection is being established) and -1 (no connection: the caller
// repeats the attempt later): a TLS failure, the attempt is to be repeated in MQTT_RECONNECT_DELAY_MAX seconds,
// and a TLS failure after which the attempts are over (see MQTTClient::SetTLS())
#define MQTT_CONNECT_TLS_FAILED -2
#define MQTT_CONNECT_TLS_GIVEN_UP -3

// the longest pause between attempts to restore the connection, seconds
#define MQTT_RECONNECT_DELAY_MAX 10
// the longest wait for the broker to complete QoS 1/2 messages and to process the packets sent before termination, msec
#define MQTT_FLUSH_TIMEOUT 2000
// topic of the unsubscription which makes the broker confirm the processing of the previous packets
#define MQTT_FLUSH_TOPIC "owfs-mqtt-gw/flush"

//
// Connection to the broker served by its own thread (MainLoop): the thread sends and receives the packets of the
// connection (other threads only queue them: the library works in "threaded" mode) and restores the connection
// when it is lost. The thread is started by a successful Connect() and stopped by Terminate().
// The thread gives the connection up (and calls the failure handler) when the broker refuses the credentials
// or when TLS fails too many times in a row.
//
class MQTTClient : public MQTTConnector, public mosqpp::mosquittopp {
public:
	// reasons the connection is given up for (see SetFailureHandler())
	enum Failure {
		FAIL_AUTH = 1, // the broker has refused the connection because of the credentials
		FAIL_TLS = 2   // TLS has failed more times in a row than it is allowed to
	};

	MQTTClient(const string &id, const string &host, int port, int keepalive) : MQTTConnector(host, port, keepalive), mosquittopp(id.c_str()),
		m_tls(false), m_tlsRetries(0), m_stop(false), m_unsubAcked(0), m_publishing(0), m_tlsFailures(0),
		m_reconnects(0), m_connected(false), m_authRefused(false), m_tlsGivenUp(false) {

	}

    virtual ~MQTTClient();
    // credentials of the connection, to be set before Connect(): an empty user name means a connection without them,
    // an empty password - a user name without a password. They are never logged
    void SetCredentials(const string &username, const string &password);
    // TLS of the connection, to be set before Connect(): CA certificates the broker is verified with (a file, a directory
    // or both), optional certificate and key of the client (both or none; the key is not encrypted), optional version
    // of the protocol (empty - the default of the library). "insecure" turns off the check of the host name against
    // the certificate of the broker (the certificate itself is verified anyway). "retries" is the number of reconnections
    // after a TLS failure: when they all fail the same way, the connection is given up.
    // Returns -1 if TLS can not be used: the library is built without it or does not accept the parameters, a file is not readable
    int SetTLS(const string &cafile, const string &capath, const string &certfile, const string &keyfile,
            const string &version, bool insecure, int retries);
    // The handler is called (by the client thread) when the connection is given up:
    //  - FAIL_AUTH: the broker refuses the connection because of the credentials (CONNACK codes 4 and 5: the broker
    //    does not tell a wrong password from the lack of rights);
    //  - FAIL_TLS: TLS connection is not established in the allowed number of attempts.
    // The connection is not restored after that: the client is of no use till the configuration or the broker is changed
    void SetFailureHandler(const std::function<void(Failure)> &handler) { m_failureHandler = handler; }
    virtual int Connect(MQTTCallbackInterface *handler);
    virtual void Disconnect();
    virtual int Publish(int *mid, const string& topic, const string& payload, int qos = 0, bool retain = false);
    virtual int Subscribe(int *mid, const string& sub, int qos = 0);
    virtual int Unsubscribe(int *mid, const string& sub);
    void Terminate();

	virtual void on_connect(int rc);
	virtual void on_disconnect(int rc);
	virtual void on_publish(int mid);
	virtual void on_message(const struct mosquitto_message *message);
	virtual void on_subscribe(int mid, int qos_count, const int *granted_qos);
	virtual void on_unsubscribe(int mid);
	virtual void on_log(int level, const char *str);
	virtual void on_error();

private:
    void MainLoop();
    bool WaitStop(int sec); // pause interrupted by Terminate(): true if the client is being terminated
    void Flush();           // wait for the broker to process the packets sent before
    bool TLSFailure(bool handshake); // a TLS failure of the connection is counted: true if the attempts are over
    // the file (or the directory) of a TLS parameter is accessible; otherwise the error is logged. Static: no state of the client is used
    static bool TLSPathUsable(const char *param, const string &path, bool dir);
    string m_username;
    string m_password;
    bool m_tls;       // the connection uses TLS
    int m_tlsRetries; // reconnections allowed after a TLS failure
    std::function<void(Failure)> m_failureHandler;
    std::thread m_wrkThrd;
    std::atomic<bool> m_stop; // Terminate() is called
    std::mutex m_stopLock;    // for m_stopCv, guards m_unsubAcked and the QoS 1/2 messages below
    std::condition_variable m_stopCv;
    int m_unsubAcked;         // message id of the latest unsubscription confirmed by the broker
    std::set<int> m_pubPending; // message ids of QoS 1/2 messages published but not completed yet
    std::set<int> m_pubEarly;   // message ids of completions which have come before their publish() has returned
    int m_publishing;           // QoS 1/2 publish() calls in progress
    // TLS failures in a row: counted by the thread which connects (the caller of Connect(), then the client thread),
    // read by any thread which gets a message of the library (see on_log())
    std::atomic<unsigned> m_tlsFailures;
    // used by the client thread only (callbacks are called by it too)
    unsigned m_reconnects; // failed attempts to restore the connection since it was lost
    bool m_connected;      // the broker has accepted the connection, which is not closed yet
    bool m_authRefused;    // the broker has refused the connection because of the credentials
    bool m_tlsGivenUp;     // TLS has failed more times in a row than it is allowed to
};
