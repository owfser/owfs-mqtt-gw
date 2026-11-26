//
// owfs<->mqtt gateway/mapper/translator
// mqtt client module
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#include <string>
#include <chrono>
#include <stdio.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <sys/stat.h>

#include <chrono>
#include <thread>

using namespace std;

#include <mosquittopp.h>

#include "common_defs.h"
#include "file_logger.h"
#include "mqtt_iface.h"
#include "mqtt_client.h"

USED static char s_RCSVersion[] = "$Id: mqtt_client.cpp 576 2026-11-21 19:05:23Z maxwolf $";


MQTTClient::~MQTTClient() {
	DBGLOG0(LOG_DEBUG, "MQTTClient::~MQTTClient()");
	Terminate();
}

void MQTTClient::SetCredentials(const string &username, const string &password) {
	m_username = username;
	m_password = password;
}

//
// OpenSSL asks the terminal for the password of an encrypted key unless a callback gives it. The gateway has neither
// the password nor (as a daemon) the terminal: the callback gives nothing, so such a key just fails to load
//
static int NoKeyPassword(char *, int, int, void *) {
	return 0;
}

// The file (or the directory) of a TLS parameter is checked beforehand: libmosquitto does not tell which one it can not open
bool MQTTClient::TLSPathUsable(const char *param, const string &path, bool dir) {
	if (path.empty()) {
		return true; // the parameter is not given
	}
	struct stat st;
	if ((stat(path.c_str(), &st) < 0) || (access(path.c_str(), dir ? (R_OK | X_OK) : R_OK) < 0)) {
		syslog(LOG_ERR, "%s [%s] is not accessible (%d): %s", param, path.c_str(), errno, ::strerror(errno));
		return false;
	}
	if (dir != (S_ISDIR(st.st_mode) != 0)) {
		syslog(LOG_ERR, "%s [%s] is not a %s", param, path.c_str(), dir ? "directory" : "file");
		return false;
	}
	return true;
}

int MQTTClient::SetTLS(const string &cafile, const string &capath, const string &certfile, const string &keyfile,
		const string &version, bool insecure, int retries) {
	bool ok = TLSPathUsable("mqtt_cafile", cafile, false); // every parameter is checked: all the errors are reported at once
	ok = TLSPathUsable("mqtt_capath", capath, true) && ok;
	ok = TLSPathUsable("mqtt_certfile", certfile, false) && ok;
	ok = TLSPathUsable("mqtt_keyfile", keyfile, false) && ok;
	if (!ok) {
		return -1;
	}
	// libmosquitto keeps the parameters; the files are loaded with every connection (see TLSFailure())
	int rc = tls_set(cafile.empty() ? NULL : cafile.c_str(), capath.empty() ? NULL : capath.c_str(),
			certfile.empty() ? NULL : certfile.c_str(), keyfile.empty() ? NULL : keyfile.c_str(), NoKeyPassword);
	if (rc == MOSQ_ERR_NOT_SUPPORTED) {
		syslog(LOG_ERR, "mqtt connection to [%s:%d] can not use TLS: libmosquitto is built without it", m_host.c_str(), m_port);
		return -1;
	}
	if (rc != MOSQ_ERR_SUCCESS) {
		syslog(LOG_ERR, "TLS of mqtt connection to [%s:%d] is not set (%d): %s", m_host.c_str(), m_port, rc, mosqpp::strerror(rc));
		return -1;
	}
	// the first argument is SSL_VERIFY_PEER, the default of the library: the certificate of the broker is always verified
	if (!version.empty() && ((rc = tls_opts_set(1, version.c_str())) != MOSQ_ERR_SUCCESS)) {
		syslog(LOG_ERR, "mqtt_tls_version [%s] is not accepted by libmosquitto (%d): %s", version.c_str(), rc, mosqpp::strerror(rc));
		return -1;
	}
	if (insecure && ((rc = tls_insecure_set(true)) != MOSQ_ERR_SUCCESS)) {
		syslog(LOG_ERR, "mqtt_tls_insecure is not set (%d): %s", rc, mosqpp::strerror(rc));
		return -1;
	}
	m_tls = true;
	m_tlsRetries = retries;
	syslog(LOG_INFO, "mqtt connection to [%s:%d] uses TLS%s%s%s", m_host.c_str(), m_port, version.empty() ? "" : " ", version.c_str(),
			certfile.empty() ? "" : " with a certificate of the client");
	if (insecure) {
		syslog(LOG_WARNING, "mqtt_tls_insecure: the host name of mqtt broker [%s:%d] is not checked against its certificate",
				m_host.c_str(), m_port);
	}
	return 1;
}

//
// A TLS failure of the connection. libmosquitto reports all of them with the same code and no reason:
//  - the handshake has failed: the certificate of the broker is not accepted (it is not issued by the given CA, is not valid
//    at the current time - e.g. the clock is not set yet after the boot, - or does not match the host name), the broker
//    does not accept the certificate of the client or the version of the protocol, the port is not a TLS one,
//    or the connection is closed in the middle of the handshake;
//  - TLS is not set up after the connection to the broker: the certificates or the key are not loaded (the library
//    reports that to on_log()).
// Hardly any of them goes away by itself, and every failed handshake leaves some memory lost by libmosquitto 1.4, so
// the attempts are limited: after m_tlsRetries reconnections in a row failed the same way the connection is given up.
// The failures are counted till the broker answers over TLS (see on_connect()); failures of the network are not counted.
// The first failure is logged as an error with its possible reasons, the next ones - for debugging only; giving up
// is an error as well.
// Returns true when the attempts are over.
//
bool MQTTClient::TLSFailure(bool handshake) {
	unsigned failures = ++m_tlsFailures;
	int level = (failures == 1) ? LOG_ERR : LOG_DEBUG;
	if (handshake) {
		syslog(level, "mqtt TLS handshake with [%s:%d] failed (failure %u, mqtt_tls_retries is %d): the certificate "
				"of the broker is not accepted (unknown CA, not valid at the current time, another host name), or the broker "
				"does not accept the certificate of the client or the TLS version, or the port is not a TLS one",
				m_host.c_str(), m_port, failures, m_tlsRetries);
	} else {
		syslog(level, "mqtt TLS connection to [%s:%d] is not set up (failure %u, mqtt_tls_retries is %d): "
				"the certificates or the key are not loaded, or the handshake is refused at once",
				m_host.c_str(), m_port, failures, m_tlsRetries);
	}
	if (failures <= (unsigned)m_tlsRetries) {
		return false; // the attempt is repeated
	}
	syslog(LOG_ERR, "mqtt TLS connection to [%s:%d] has failed %u time%s in a row: no reconnection",
			m_host.c_str(), m_port, failures, (failures == 1) ? "" : "s");
	m_tlsGivenUp = true;
	return true;
}

int MQTTClient::Connect(MQTTCallbackInterface *handler) {
    int rc;
	DBGLOG0(LOG_DEBUG, "MQTTClient::Connect()");
	m_handler = handler;
	if (!m_username.empty()) {
		// libmosquitto keeps the credentials and sends them with every reconnection as well
		if ((rc = username_pw_set(m_username.c_str(), m_password.empty() ? NULL : m_password.c_str())) != MOSQ_ERR_SUCCESS) {
			syslog(LOG_ERR, "mqtt credentials of user [%s] are not set (%d): %s", m_username.c_str(), rc, mosqpp::strerror(rc));
			return -1;
		}
	}
	threaded_set(true); // packets are sent by the client thread only, other threads just queue them
	if ((rc = connect(m_host.c_str(), m_port, m_keepAlive)) != MOSQ_ERR_SUCCESS) {
		threaded_set(false); // see Terminate()
		if (rc == MOSQ_ERR_TLS) { // counted like the failures of the client thread, but it is the caller who repeats the attempt
			return TLSFailure(false) ? MQTT_CONNECT_TLS_GIVEN_UP : MQTT_CONNECT_TLS_FAILED;
		}
		syslog(LOG_ERR, "mqtt connect to [%s:%d] failed (%d)", m_host.c_str(), m_port, rc);
		return -1;
	}
	DBGLOG0(LOG_DEBUG, "Starting mqtt work loop");
	m_stop = false;
	m_reconnects = 0;
	m_connected = false;
	m_authRefused = false;
	m_tlsGivenUp = false; // TLS failures counted above go on being counted: the handshake is still ahead
	m_wrkThrd =std::thread(&MQTTClient::MainLoop, this);
	return 1;
}

void MQTTClient::Disconnect() {
	DBGLOG0(LOG_DEBUG, "MQTTClient::Connect()");
	disconnect();
}


//
// Work loop of the client thread. The connection is restored by the loop itself rather than by loop_forever(): the latter
// leaves the loop for good after some errors, and its reconnection may cancel the disconnection requested by Terminate().
// Pauses before the attempts to restore the connection grow from 1 to MQTT_RECONNECT_DELAY_MAX seconds and are interrupted
// by Terminate(). The loop finishes when the client is terminated and its connection is closed: the packets queued before
// the disconnection (e.g. clean up of the topics by the drivers) are sent.
// The loop finishes as well when the connection is given up: the broker refuses it because of the credentials, or TLS
// fails too many times in a row (see TLSFailure()). The connection is not restored then, and the handler set
// by SetFailureHandler() is called.
//
void MQTTClient::MainLoop() {
	DBGLOG0(LOG_DEBUG, "MQTTClient::MainLoop()");
	for (;;) {
		int rc = loop(1000, 1);
		if (rc == MOSQ_ERR_SUCCESS) {
			continue;
		}
		if (m_stop) {
			break; // disconnected by Terminate()
		}
		if (m_authRefused) {
			break; // see on_connect()
		}
		if ((rc == MOSQ_ERR_TLS) && TLSFailure(true)) { // the handshake has failed: libmosquitto has closed the connection
			break;
		}
		if (socket() >= 0) { // the connection is still open (select() has failed): go on with it after a pause
			DBGLOG(LOG_DEBUG, "mqtt loop error (%d): %s", rc, mosqpp::strerror(rc));
			if (WaitStop(1)) {
				break;
			}
			continue;
		}
		// the connection is lost (see on_disconnect()), refused by the broker or not restored by the previous attempt
		int delay = MQTT_RECONNECT_DELAY_MAX;
		if ((m_reconnects < 4) && ((1 << m_reconnects) < delay)) {
			delay = 1 << m_reconnects;
		}
		++m_reconnects;
		if (WaitStop(delay)) {
			break;
		}
		DBGLOG(LOG_DEBUG, "mqtt reconnection attempt %u after %d sec", m_reconnects, delay);
		if ((rc = reconnect()) == MOSQ_ERR_TLS) {
			if (TLSFailure(false)) {
				break;
			}
		} else if (rc != MOSQ_ERR_SUCCESS) {
			syslog((m_reconnects == 1) ? LOG_WARNING : LOG_DEBUG, "mqtt reconnection to [%s:%d] failed (%d): %s, retrying",
					m_host.c_str(), m_port, rc, (rc == MOSQ_ERR_ERRNO) ? ::strerror(errno) : mosqpp::strerror(rc));
		} else if (m_stop) {
			disconnect(); // Terminate() has been called during the reconnection, which has reset its disconnection request
		}
	}
	if ((m_authRefused || m_tlsGivenUp) && !m_stop && m_failureHandler) {
		m_failureHandler(m_authRefused ? FAIL_AUTH : FAIL_TLS); // the client is of no use any more: the application decides what to do
	}
	DBGLOG0(LOG_DEBUG, "MQTTClient::MainLoop() finished");
}

bool MQTTClient::WaitStop(int sec) {
	unique_lock<mutex> l(m_stopLock);
	return m_stopCv.wait_for(l, std::chrono::seconds(sec), [this] { return m_stop.load(); });
}

//
// libmosquitto closes the socket right after sending DISCONNECT. When some data (e.g. acknowledgements) has come but
// has not been read yet, the closing resets the connection, and the broker drops the packets it has not read yet:
// the clean up of the topics by the drivers gets lost. So before the disconnection:
//  - the client waits for the completion of QoS 1 and 2 messages (PUBACK, PUBCOMP): libmosquitto keeps the messages above
//    its in-flight limit till the previous ones are completed, the broker holds QoS 2 messages above its own limit without
//    PUBREC, and a QoS 2 message takes effect only upon PUBREL;
//  - then it sends an unsubscription and waits for its acknowledgement: the broker processes the packets in order, so by
//    then it has processed all the previous packets, and the client thread has read their acknowledgements.
//
void MQTTClient::Flush() {
	if (socket() < 0) {
		return; // no connection
	}
	unique_lock<mutex> l(m_stopLock);
	if (!m_stopCv.wait_for(l, std::chrono::milliseconds(MQTT_FLUSH_TIMEOUT), [this] { return m_pubPending.empty(); })) {
		syslog(LOG_WARNING, "mqtt broker [%s:%d] has not completed %zu QoS 1/2 messages in %d msec",
				m_host.c_str(), m_port, m_pubPending.size(), MQTT_FLUSH_TIMEOUT);
	}
	l.unlock();
	int mid = 0;
	int rc = unsubscribe(&mid, MQTT_FLUSH_TOPIC);
	if (rc != MOSQ_ERR_SUCCESS) {
		DBGLOG(LOG_DEBUG, "mqtt flush is not sent (%d)", rc); // the connection is lost
		return;
	}
	l.lock();
	if (!m_stopCv.wait_for(l, std::chrono::milliseconds(MQTT_FLUSH_TIMEOUT), [this, mid] { return m_unsubAcked == mid; })) {
		syslog(LOG_WARNING, "mqtt broker [%s:%d] has not confirmed the processing of the last packets in %d msec",
				m_host.c_str(), m_port, MQTT_FLUSH_TIMEOUT);
	}
}

int MQTTClient::Publish(int *mid, const string& topic, const string& payload, int qos, bool retain) {
	DBGLOG(LOG_DEBUG, "MQTTClient::Publish(%s,%s)(%d,%d)", topic.c_str(), payload.c_str(), qos, retain);
	if (qos == 0) {
		return mosqpp::mosquittopp::publish(mid, topic.c_str(), payload.length(), payload.c_str(), qos, retain);
	}
	if (socket() < 0) {
		// libmosquitto would keep such a message till the reconnection, while the drivers publish it once again
		// themselves: a lot of stale messages would be kept and sent during a long outage
		return MOSQ_ERR_NO_CONN;
	}
	// QoS 1 and 2 messages are tracked till their completion (see Flush()); the completion may come before publish() returns
	int m = 0;
	{
		lock_guard<mutex> l(m_stopLock);
		++m_publishing;
	}
	int rc = mosqpp::mosquittopp::publish(&m, topic.c_str(), payload.length(), payload.c_str(), qos, retain);
	{
		lock_guard<mutex> l(m_stopLock);
		if ((rc == MOSQ_ERR_SUCCESS) && (m_pubEarly.erase(m) == 0)) {
			m_pubPending.insert(m);
		}
		if (--m_publishing == 0) {
			m_pubEarly.clear(); // the rest are completions of QoS 0 messages
		}
	}
	if (mid != NULL) {
		*mid = m;
	}
	return rc;
}

 int MQTTClient::Subscribe(int *mid, const string& sub, int qos) {
	 DBGLOG(LOG_DEBUG, "MQTTClient::Subscribe(%s)(%d)", sub.c_str(), qos);
	return mosqpp::mosquittopp::subscribe(mid, sub.c_str(), qos);
}

 int MQTTClient::Unsubscribe(int *mid, const string& sub) {
	DBGLOG(LOG_DEBUG, "MQTTClient::Unsubscribe(%s)", sub.c_str());
	return mosqpp::mosquittopp::unsubscribe(mid, sub.c_str());
}

void MQTTClient::Terminate() {
	DBGLOG0(LOG_DEBUG, "MQTTClient::Terminate()");
	// the loop thread exists only after a successful connect, so there is nothing to do
	// for a client which has never been connected or has been terminated already
	if (!m_wrkThrd.joinable()) {
		return;
	}
	Flush();
	DBGLOG0(LOG_DEBUG, "disconnecting and stopping mqtt loop");
	{
		lock_guard<mutex> l(m_stopLock); // so a pause of the client thread can not miss the notification
		m_stop = true;
	}
	m_stopCv.notify_all();
	// the client thread sends the queued packets and DISCONNECT, then finishes (see MainLoop() for the other cases);
	// loop_stop() is not used: the loop is not started by loop_start(), and in "threaded" mode libmosquitto 1.4
	// would cancel the thread which has created the client
	disconnect();
	DBGLOG0(LOG_DEBUG, "joining mqtt loop tread");
	m_wrkThrd.join();
	DBGLOG0(LOG_DEBUG, "mqtt loop tread joined");
	threaded_set(false); // for the same reason libmosquitto would cancel that thread on destruction from another one
	syslog(LOG_INFO, "mqtt client terminated");
}


void MQTTClient::on_connect(int rc) {
	DBGLOG(LOG_DEBUG, "MQTTClient::on_connect(%d)", rc);
	m_tlsFailures = 0; // whatever the broker answers, the answer has come: TLS (if any) works
	if (rc == 0) {
		syslog(LOG_INFO, "mqtt %sconnection to [%s:%d] established", m_tls ? "TLS " : "", m_host.c_str(), m_port);
		m_reconnects = 0;
		m_connected = true;
	} else if ((rc == MQTT_CONNACK_BAD_CREDENTIALS) || (rc == MQTT_CONNACK_NOT_AUTHORIZED)) {
		// the broker does not accept the credentials of the configuration (or their absence): another attempt would give
		// the same, so the connection is not restored, and the application is told about it (see MainLoop())
		syslog(LOG_ERR, "mqtt connection to [%s:%d] %s%s%s refused (%d): %s The credentials are not accepted: no reconnection",
				m_host.c_str(), m_port, m_username.empty() ? "without credentials" : "of user [", m_username.c_str(),
				m_username.empty() ? "" : "]", rc, mosqpp::connack_string(rc));
		m_authRefused = true;
	} else { // repeated refusals are not logged as errors: the attempts go on every MQTT_RECONNECT_DELAY_MAX seconds
		syslog((m_reconnects <= 1) ? LOG_ERR : LOG_DEBUG, "mqtt connection to [%s:%d] %s%s%s refused (%d): %s",
				m_host.c_str(), m_port, m_username.empty() ? "without credentials" : "of user [", m_username.c_str(),
				m_username.empty() ? "" : "]", rc, mosqpp::connack_string(rc));
	}
	if (m_handler) {
		m_handler->OnConnect(rc);
	}
}

void MQTTClient::on_disconnect(int rc) {
	DBGLOG(LOG_DEBUG, "MQTTClient::on_disconnect(%d)", rc);
	if (m_connected && (rc != 0)) {
		syslog(LOG_WARNING, "mqtt connection to [%s:%d] lost (%d), reconnecting", m_host.c_str(), m_port, rc);
	}
	m_connected = false;
	if (m_handler) {
		m_handler->OnDisconnect(rc);
	}
}

void MQTTClient::on_publish(int mid) { // QoS 0 message is sent, QoS 1 one is acknowledged, QoS 2 one is completed
	DBGLOG0(LOG_DEBUG, "MQTTClient::on_publish()");
	{
		lock_guard<mutex> l(m_stopLock);
		if ((m_pubPending.erase(mid) == 0) && (m_publishing > 0)) {
			m_pubEarly.insert(mid); // see Publish()
		}
	}
	m_stopCv.notify_all(); // see Flush()
	if (m_handler) {
		m_handler->OnPublish(mid);
	}
}

void MQTTClient::on_message(const struct mosquitto_message *message) {
	DBGLOG(LOG_DEBUG, "MQTTClient::on_message([%s],[%.*s],%d bytes)", message->topic, // payload is not NUL-terminated: print it by length
			message->payloadlen, message->payload?(const char*)message->payload:"", message->payloadlen);
	if (m_handler) {
		m_handler->OnMessage(message);
	}
}

void MQTTClient::on_subscribe(int mid, int qos_count, const int *granted_qos) {
	DBGLOG(LOG_DEBUG, "MQTTClient::on_subscribe(%d, %p, %d)", qos_count, granted_qos, granted_qos?*granted_qos:-999);
	if (m_handler) {
		m_handler->OnSubscribe(mid, qos_count, granted_qos);
	}
}

void MQTTClient::on_unsubscribe(int mid) {
	DBGLOG0(LOG_DEBUG, "MQTTClient::on_unsubscribe()");
	{
		lock_guard<mutex> l(m_stopLock);
		m_unsubAcked = mid;
	}
	m_stopCv.notify_all(); // see Flush()
	if (m_handler) {
		m_handler->OnUnsubscribe(mid);
	}
}

//
// Messages of libmosquitto. Its errors and warnings go to the log of the gateway: that is the only way the library tells
// what is wrong with the certificates and the key (it gives no reason of a failed handshake though). While TLS failures
// are being repeated, the errors repeat as well, so they are logged like the failures themselves (see TLSFailure())
//
void MQTTClient::on_log(int level, const char *str) {
	if (level == MOSQ_LOG_ERR) {
		syslog((m_tlsFailures == 0) ? LOG_ERR : LOG_DEBUG, "libmosquitto [%s:%d]: %s", m_host.c_str(), m_port, str);
	} else if (level == MOSQ_LOG_WARNING) {
		syslog(LOG_WARNING, "libmosquitto [%s:%d]: %s", m_host.c_str(), m_port, str);
	} else {
		DBGLOG(LOG_DEBUG, "MQTTClient::on_log(%d,[%s])", level, str);
	}
}

void MQTTClient::on_error() {
	DBGLOG0(LOG_DEBUG, "MQTTClient::on_error()");
	if (m_handler) {
		m_handler->OnError();
	}
}






