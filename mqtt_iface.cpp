//
// owfs<->mqtt gateway/mapper/translator
// mqtt interface module
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#include <string>
using namespace std;
#include "common_defs.h"
#include "mqtt_iface.h"

USED static char s_RCSVersion[] = "$Id: mqtt_iface.cpp 576 2026-11-21 19:05:23Z maxwolf $";


MQTTCallbackInterface::~MQTTCallbackInterface() {}


MQTTConnector::MQTTConnector(const string &host, int port, int keepalive) {
		m_host = host;
		m_port = port;
		m_keepAlive = keepalive;
		m_handler = NULL;
}

MQTTConnector::~MQTTConnector() {};


int MQTTConnector::Connect(MQTTCallbackInterface *handler) {
	m_handler = handler;
	return 1;
};






