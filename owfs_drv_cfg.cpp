//
// owfs<->mqtt gateway/mapper/translator
// configuration reader/parser module
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#include <string>
#include <iostream>
#include <fstream>
#include <map>

using namespace std;

#include <mosquittopp.h>

#include "common_defs.h"
#include "file_logger.h"
#include "dev_config.h"
#include "mqtt_iface.h"
#include "owfs_drv.h"
#include "owfs_drv_cfg.h"

USED static char s_RCSVersion[] = "$Id: owfs_drv_cfg.cpp 576 2026-11-21 19:05:23Z maxwolf $";

// MQTT QoS levels: at most once, at least once, exactly once
bool DrvConfig::IsValidQoS(int qos) {
	return (qos >= 0) && (qos <= 2);
}

// mqtt client id (mqtt_cli_id) of the first configuration of the process unless the configuration gives its own one;
// the next configurations get their numbers appended to it: "owfs2", "owfs3" etc. (see Load())
#define MQTT_CLI_ID_DEFAULT "owfs"

// reconnections after a TLS failure of the mqtt connection (mqtt_tls_retries) unless the configuration gives their number
#define MQTT_TLS_RETRIES_DEFAULT 10

// integer flags (mqtt_retain, disabled, create_path, mqtt_tls_insecure) are 0 or 1
bool DrvConfig::IsValidFlag(int flag) {
	return (flag == 0) || (flag == 1);
}

//
// A device id which is a name of a device rather than a pattern for several ones: it has no regular expression syntax
// but one '.' at most (ids of 1-wire devices have it, while two or more of them are taken for "any char" of a pattern
// like "28............."), and it can be a name of a directory in base path
//
bool DrvConfig::IsPlainName(const string &id) {
	if (id.empty() || (id == ".") || (id.find_first_of("^$\\*+?()[]{}|/") != string::npos)) {
		return false;
	}
	size_t dot = id.find('.');
	return (dot == string::npos) || (id.find('.', dot + 1) == string::npos);
}

DrvConfig::DrvConfig() : m_mqttTLSInsecure(false), m_mqttTLSRetries(MQTT_TLS_RETRIES_DEFAULT), m_createPath(false)
{
}

DrvConfig::~DrvConfig()
{
}

string DrvConfig::GetString(const Json::Value& root, const string &id) {
	if (root.isMember(id)) {
		if (root[id].isString()) {
			return root[id].asString();
		} else {
			throw string("Param \'") + id + string("\' should be a string");
		}
	}
	throw string("Undefined str param \'")+id+'\'';
}

OptVal<string> DrvConfig::GetOptString(const Json::Value& root, const string &id) {
  OptVal<string> retVal;
	if (root.isMember(id)) {
		if (root[id].isString()) {
			retVal = root[id].asString();
		} else {
			throw string("Param \'") + id + string("\' should be a string");
		}
	}
	return retVal;
}

OptVal<string> DrvConfig::GetOptString(const Json::Value& root, const string &id, const string &defaultVal) {
  OptVal<string> retVal;
	if (root.isMember(id)) {
		if (root[id].isString()) {
			retVal = root[id].asString();
		} else {
			throw string("Param \'") + id + string("\' should be a string");
		}
	}
	retVal.SetDefault(defaultVal);
	return retVal;
}

int DrvConfig::GetInt(const Json::Value& root, const string &id) {
	if (root.isMember(id)) {
		if (root[id].isInt()) {
			return root[id].asInt();
		} else {
			throw string("Param \'") + id + string("\' should be an integer");
		}
	} else {
		throw string("Undefined int param ")+id;
	}
}

OptVal<int> DrvConfig::GetOptInt(const Json::Value& root, const string &id) {
  OptVal<int> retVal;
	if (root.isMember(id)) {
		if (root[id].isInt()) {
			retVal = root[id].asInt();
		} else {
			throw string("Param \'") + id + string("\' should be an integer");
		}
	}
	return retVal;
}

OptVal<int> DrvConfig::GetOptInt(const Json::Value& root, const string &id, int defaultVal) {
  OptVal<int> retVal;
	if (root.isMember(id)) {
		if (root[id].isInt()) {
			retVal = root[id].asInt();
		} else {
			throw string("Param \'") + id + string("\' should be an integer");
		}
	}
	retVal.SetDefault(defaultVal);
	return retVal;
}



float DrvConfig::GetFloat(const Json::Value& root, const string &id) {
	if (root.isMember(id)) {
		if (root[id].isDouble()) {
			return (float)(root[id].asDouble());
		} else {
			throw string("Param \'") + id + string("\' should be a float");
		}
	} else {
		throw string("Undefined float param ")+id;
	}
}

OptVal<float> DrvConfig::GetOptFloat(const Json::Value& root, const string &id) {
  OptVal<float> retVal;
	if (root.isMember(id)) {
		if (root[id].isDouble()) {
			retVal = (float)(root[id].asDouble());
		} else {
			throw string("Param \'") + id + string("\' should be a float");
		}
	}
	return retVal;
}

OptVal<float> DrvConfig::GetOptFloat(const Json::Value& root, const string &id, float defaultVal) {
  OptVal<float> retVal;
	if (root.isMember(id)) {
		if (root[id].isDouble()) {
			retVal = (float)(root[id].asDouble());
		} else {
			throw string("Param \'") + id + string("\' should be a float");
		}
	}
	retVal.SetDefault(defaultVal);
	return retVal;
}

//
// The shortest decimal notation of a double which is read back as the same value (13.2, not 13.199999999999999)
//
string DrvConfig::DoubleText(double v) {
	char buf[32];
	for (int prec = 1; prec <= 17; ++prec) {
		snprintf(buf, sizeof(buf), "%.*g", prec, v);
		if (strtod(buf, NULL) == v) {
			break;
		}
	}
	return buf;
}

//
// Text of a scalar parameter: a string is taken as it is, an integer is converted to its decimal notation,
// a boolean (if allowed) to "1" or "0", a real number (if allowed) to its shortest decimal notation.
// Returns false for any other value
//
bool DrvConfig::ScalarText(const Json::Value &v, bool allowBool, bool allowReal, string &s) {
	if (v.isString()) {
		s = v.asString();
	} else if (v.isBool()) {
		if (!allowBool) {
			return false;
		}
		s = v.asBool() ? "1" : "0";
	} else if (v.isInt()) {
		s = to_string(v.asInt());
	} else if (v.isUInt()) {
		s = to_string(v.asUInt());
	} else if (allowReal && v.isDouble()) {
		s = DoubleText(v.asDouble());
	} else {
		return false;
	}
	return true;
}

OptVal<string> DrvConfig::GetOptFlag(const Json::Value& root, const string &id) {
  OptVal<string> retVal;
	if (root.isMember(id)) {
		string s;
		if (!ScalarText(root[id], true, false, s)) {
			throw string("Param \'") + id + string("\' should be a string, an integer or a boolean");
		}
		retVal = s;
	}
	return retVal;
}

OptVal<string> DrvConfig::GetOptNumber(const Json::Value& root, const string &id, const string &defaultVal) {
  OptVal<string> retVal;
	if (root.isMember(id)) {
		string s;
		if (!ScalarText(root[id], false, true, s)) {
			throw string("Param \'") + id + string("\' should be a string or a number");
		}
		retVal = s;
	}
	retVal.SetDefault(defaultVal);
	return retVal;
}

OptVal<string> DrvConfig::GetOptNumber(const Json::Value& root, const string &id) {
  OptVal<string> retVal;
	if (root.isMember(id)) {
		string s;
		if (!ScalarText(root[id], false, true, s)) {
			throw string("Param \'") + id + string("\' should be a string or a number");
		}
		retVal = s;
	}
	return retVal;
}

//
// Load and parse json-formatted configuration file
//
int DrvConfig::Load(const string & cfgFileName, int instance)
{
  ifstream input_stream;
  string s;
  Json::Value cfg;
  string devId, cname;

    m_cfgFileName = cfgFileName;
	input_stream.open(cfgFileName);
	if (!input_stream.is_open()) {
		syslog(LOG_ERR, "Error opening config file %s", cfgFileName.c_str());
		return -1;
	}
	Json::Reader reader;
	bool parsedSuccess = reader.parse(input_stream, cfg, false);

	// Report failures and their locations in the document.
	if (!parsedSuccess) {
		syslog(LOG_ERR, "Failed to parse JSON file %s: %s", cfgFileName.c_str(), reader.getFormattedErrorMessages().c_str());
		return -1;
	}
	if (!cfg.isObject()) {
		syslog(LOG_ERR, "Malformed config file %s", cfgFileName.c_str());
		return -1;
	}
	try {
		m_devices.clear();
		m_devList.clear();
		m_explicitIds.clear();
		m_createPath = false;
		m_debug = GetOptInt(cfg, "debug", 0).Get();
		m_mqttCliId = GetOptString(cfg, "mqtt_cli_id", "").Get();
		if (m_mqttCliId.empty()) {
			// A broker drops the connection of a client when another one comes with the same id, so the configurations
			// of the process must not share the default id: they would keep dropping each other at the same broker
			m_mqttCliId = MQTT_CLI_ID_DEFAULT;
			if (instance > 1) {
				m_mqttCliId += to_string(instance);
			}
		}
		m_mqttHost = GetOptString(cfg, "mqtt_host", "localhost").Get();
		m_mqttPort = GetOptInt(cfg, "mqtt_port", 1883).Get();
		m_mqttKeepAlive = GetOptInt(cfg, "mqtt_keepalive", 60	).Get();
		m_mqttUsername = GetOptString(cfg, "mqtt_username", "").Get();
		m_mqttPassword = GetOptString(cfg, "mqtt_password", "").Get();
		if (m_mqttUsername.empty() && !m_mqttPassword.empty()) { // MQTT has no password without a user name
			syslog(LOG_ERR, "mqtt_password is given without mqtt_username in %s", cfgFileName.c_str());
			return -1;
		}
		m_mqttCAFile = GetOptString(cfg, "mqtt_cafile", "").Get();
		m_mqttCAPath = GetOptString(cfg, "mqtt_capath", "").Get();
		m_mqttCertFile = GetOptString(cfg, "mqtt_certfile", "").Get();
		m_mqttKeyFile = GetOptString(cfg, "mqtt_keyfile", "").Get();
		m_mqttTLSVersion = GetOptString(cfg, "mqtt_tls_version", "").Get();
		int tlsInsecure = GetOptInt(cfg, "mqtt_tls_insecure", 0).Get();
		if (!IsValidFlag(tlsInsecure)) {
			syslog(LOG_ERR, "Invalid mqtt_tls_insecure %d in %s: 0 or 1 is expected", tlsInsecure, cfgFileName.c_str());
			return -1;
		}
		m_mqttTLSInsecure = (tlsInsecure == 1);
		m_mqttTLSRetries = GetOptInt(cfg, "mqtt_tls_retries", MQTT_TLS_RETRIES_DEFAULT).Get();
		if (m_mqttTLSRetries < 0) {
			syslog(LOG_ERR, "Invalid mqtt_tls_retries %d in %s: a non-negative number of attempts is expected", m_mqttTLSRetries, cfgFileName.c_str());
			return -1;
		}
		if (m_mqttCertFile.empty() != m_mqttKeyFile.empty()) { // a certificate of the client is of no use without its key and vice versa
			syslog(LOG_ERR, "mqtt_certfile and mqtt_keyfile are to be given together in %s", cfgFileName.c_str());
			return -1;
		}
		if (!IsMQTTTLS() && (!m_mqttCertFile.empty() || !m_mqttTLSVersion.empty() || m_mqttTLSInsecure)) {
			// TLS is turned on by CA certificates only: otherwise the connection would be left unencrypted without a notice
			syslog(LOG_ERR, "TLS parameters of mqtt connection are given without mqtt_cafile or mqtt_capath in %s", cfgFileName.c_str());
			return -1;
		}
		m_owServer =GetOptString(cfg, "owfs_server", "").Get();
		m_basePath = GetOptString(cfg, "base_path", "/mnt/1wire/").Get();
		m_scanMask = GetOptString(cfg, "scan_mask", "??.????????????").Get();
		m_topicBase = GetOptString(cfg, "topic_base", "/devices/owfs-").Get();
		m_rescanInterval = GetOptInt(cfg, "rescan_interval", 60 * 1000).Get();
		if (m_rescanInterval <= 0) { // the next rescan is scheduled in rescan_interval, so it has to be a real period
			syslog(LOG_ERR, "Invalid rescan_interval %d in %s: a positive number of milliseconds is expected", m_rescanInterval, cfgFileName.c_str());
			return -1;
		}
		int createPath = GetOptInt(cfg, "create_path", 0).Get();
		if (!IsValidFlag(createPath)) {
			syslog(LOG_ERR, "Invalid create_path %d in %s: 0 or 1 is expected", createPath, cfgFileName.c_str());
			return -1;
		}
		m_createPath = (createPath == 1);
		if (m_createPath && !m_owServer.empty()) {
			syslog(LOG_WARNING, "create_path is ignored in %s: it is for a plain file system, while owfs_server is given", cfgFileName.c_str());
		}
		if (!cfg.isMember("devices")) {
			syslog(LOG_ERR, "No devices configured in %s", cfgFileName.c_str());
			return -1;
		}
		const Json::Value &devices = cfg.get("devices", cfg.null);
		if (!devices.isArray()) {
			syslog(LOG_ERR, "Invalid devices configuration in %s", cfgFileName.c_str());
			return -1;
		}
		for (Json::ArrayIndex i = 0; i < devices.size(); ++i) {
			const Json::Value &dev = devices[i];
			devId.clear();
			cname.clear();
			if (!dev.isObject()) { // members of anything else are not accessible
				syslog(LOG_ERR, "Device #%u in %s is not an object", (unsigned)i, cfgFileName.c_str());
				return -1;
			}
			devId = GetString(dev, "id");
			if (m_devices.find(devId) != m_devices.end()) {
				syslog(LOG_ERR, "Duplicate definition of device pattern [%s]; in %s", devId.c_str(), cfgFileName.c_str());
				return -1;
			}
			OWDeviceConfigTemplate& dt = m_devices[devId];
			m_devList.push_back(m_devices.find(devId));
			if (IsPlainName(devId)) {
				m_explicitIds.push_back(devId);
			}
			try {
				dt.m_idTmpl = regex(devId, std::regex::icase);
			} catch (const std::regex_error& e) {
				syslog(LOG_ERR, "Device id [%s] is invalid regex for matching in %s: %s", devId.c_str(), cfgFileName.c_str(), e.what());
				return -1;
			}
			dt.m_descr = GetOptString(dev, "descr", "");
			dt.m_pollInterval = GetOptInt(dev, "poll_interval", 15000);
			dt.m_timeStamping = GetOptInt(dev, "time_stamp", 1);
			dt.m_retries = GetOptInt(dev, "retries", 3);
			if (dt.m_retries.Get() <= 0) { // every owfs access of a device control makes "retries" attempts
				syslog(LOG_ERR, "Invalid retries %d for device [%s] in %s: a positive number of attempts is expected", dt.m_retries.Get(), devId.c_str(), cfgFileName.c_str());
				return -1;
			}
			dt.m_graceCycles = GetOptInt(dev, "grace_cycles", 2);
			dt.m_persist = GetOptInt(dev, "persist", 0);
			dt.m_mqttQoS = GetOptInt(dev, "mqtt_qos", 0);
			if (!IsValidQoS(dt.m_mqttQoS.Get())) {
				syslog(LOG_ERR, "Invalid mqtt_qos %d for device [%s] in %s: 0, 1 or 2 is expected", dt.m_mqttQoS.Get(), devId.c_str(), cfgFileName.c_str());
				return -1;
			}
			dt.m_mqttRetain = GetOptInt(dev, "mqtt_retain", 1);
			if (!IsValidFlag(dt.m_mqttRetain.Get())) {
				syslog(LOG_ERR, "Invalid mqtt_retain %d for device [%s] in %s: 0 or 1 is expected", dt.m_mqttRetain.Get(), devId.c_str(), cfgFileName.c_str());
				return -1;
			}
			dt.m_disabled = GetOptInt(dev, "disabled", 0);
			if (!IsValidFlag(dt.m_disabled.Get())) {
				syslog(LOG_ERR, "Invalid disabled %d for device [%s] in %s: 0 or 1 is expected", dt.m_disabled.Get(), devId.c_str(), cfgFileName.c_str());
				return -1;
			}

			if (!dev.isMember("controls")) {
				continue; // device template is allowed to skip control definitions
			}
			const Json::Value &controls = dev.get("controls", cfg.null);
			if (!controls.isArray()) {
				syslog(LOG_ERR, "Invalid controls configuration for device [%s] in %s", devId.c_str(), cfgFileName.c_str());
				return -1;
			}
			for (Json::ArrayIndex j = 0; j < controls.size(); ++j) {
				const Json::Value &ctl = controls[j];
				string typeName;
				cname.clear();
				if (!ctl.isObject()) {
					syslog(LOG_ERR, "Control #%u of device [%s] in %s is not an object", (unsigned)j, devId.c_str(), cfgFileName.c_str());
					return -1;
				}
				cname = GetString(ctl, "name");
				if (dt.m_controlTemplates.find(cname) != dt.m_controlTemplates.end()) {
					syslog(LOG_ERR, "Duplicate definition of control [%s] for device [%s] in %s", cname.c_str(), devId.c_str(), cfgFileName.c_str());
					return -1;
				}
				OWControlConfigTemplate& ct = dt.m_controlTemplates[cname];
				ct.m_type = GetOptString(ctl, "data_type", "text");
				if (ct.m_type.Assigned()) { // check explicitly specified type name
					typeName = ct.m_type.Get();
					if ((typeName.compare("int") != 0) &&
						(typeName.compare("float") != 0) &&
						(typeName.compare("text") != 0)) {
						syslog(LOG_ERR, "Invalid control type [%s] of control [%s] for device [%s] in %s", typeName.c_str(), cname.c_str(), devId.c_str(), cfgFileName.c_str());
						return -1;
					}
				}
				ct.m_mqttName = GetOptString(ctl, "mqtt_name", "");
				ct.m_mqttType = GetOptString(ctl, "mqtt_type");
				ct.m_mqttOrder = GetOptInt(ctl, "mqtt_order");
				ct.m_mqttMax = GetOptNumber(ctl, "mqtt_max"); // published as text: a real number or a string is allowed
				ct.m_mqttMin = GetOptNumber(ctl, "mqtt_min");
				ct.m_mqttQoS = GetOptInt(ctl, "mqtt_qos", 0); // the default is replaced by mqtt_qos of the device (see OWDeviceData)
				if (!IsValidQoS(ct.m_mqttQoS.Get())) {
					syslog(LOG_ERR, "Invalid mqtt_qos %d of control [%s] for device [%s] in %s: 0, 1 or 2 is expected",
							ct.m_mqttQoS.Get(), cname.c_str(), devId.c_str(), cfgFileName.c_str());
					return -1;
				}
				ct.m_mqttRetain = GetOptInt(ctl, "mqtt_retain", 1); // the default is replaced by mqtt_retain of the device
				if (!IsValidFlag(ct.m_mqttRetain.Get())) {
					syslog(LOG_ERR, "Invalid mqtt_retain %d of control [%s] for device [%s] in %s: 0 or 1 is expected",
							ct.m_mqttRetain.Get(), cname.c_str(), devId.c_str(), cfgFileName.c_str());
					return -1;
				}
				ct.m_mqttUnits = GetOptString(ctl, "mqtt_units");
				ct.m_mqttRoom = GetOptString(ctl, "mqtt_room");
				ct.m_changesOnly = GetOptInt(ctl, "changes_only", 1);
				ct.m_read = GetOptFlag(ctl, "read");
				ct.m_write = GetOptFlag(ctl, "write");
				// the values are checked here to report errors at startup; they are parsed again when a device is configured
				int flag;
				ControlCvt::SeparateWriteControl swc;
				string swcName;
				if (ct.m_read.Assigned() && !OWControlConfig::ParseFlag(ct.m_read.Get(), flag)) {
					syslog(LOG_ERR, "Invalid read [%s] of control [%s] for device [%s] in %s: an integer is expected",
							ct.m_read.Get().c_str(), cname.c_str(), devId.c_str(), cfgFileName.c_str());
					return -1;
				}
				if (ct.m_write.Assigned() && !OWControlConfig::ParseWrite(ct.m_write.Get(), flag, swc, swcName)) {
					syslog(LOG_ERR, "Invalid write [%s] of control [%s] for device [%s] in %s: an integer or <level|edge|fall>,<file> is expected",
							ct.m_write.Get().c_str(), cname.c_str(), devId.c_str(), cfgFileName.c_str());
					return -1;
				}
				ct.m_readFmt = GetOptString(ctl, "read_fmt", "");
				ct.m_pubFmt = GetOptString(ctl, "publish_fmt", "");
				ct.m_recvFmt = GetOptString(ctl, "receive_fmt", "");
				ct.m_writeFmt= GetOptString(ctl, "write_fmt", "");
				ct.m_updateDelay = GetOptInt(ctl, "update_delay", 100);
				ct.m_initVal = GetOptString(ctl, "init_val");

				if (!(typeName.compare("text") == 0)) {
					ct.m_mult = GetOptNumber(ctl, "mult", "1");
					ct.m_div = GetOptNumber(ctl, "div", "1");
					ct.m_offs = GetOptNumber(ctl, "offset", "0");
				}
			}
		}

	} catch (const string &err) {
		syslog(LOG_ERR, "Config file %s error (dev [%s], ctl [%s]): %s", cfgFileName.c_str(), devId.c_str(), cname.c_str(), err.c_str());
		return -1;
	} catch (const std::exception &e) { // jsoncpp errors among others: they are not runtime_error in jsoncpp 1.x
		syslog(LOG_ERR, "Error processing config file %s (dev [%s], ctl [%s]): %s", cfgFileName.c_str(), devId.c_str(), cname.c_str(), e.what());
		return -1;
	}
	DumpConfigTemplate();
	return 1;
}

//
// Check control configuration consistency
//
bool DrvConfig::ValidateControl(const OWControlConfig &cctl, string &errDescr) const {
	if (!cctl.m_read && !cctl.m_write) {
		errDescr = "Either read or write properties should be active";
		return false;
	}
	return true;
}

//
// Check device configuration consistency
//
bool DrvConfig::ValidateDevice(const char *id, const OWDeviceData &dev) const {
	string errDescr;
	if (dev.m_controls.size() == 0) {
		syslog(LOG_ERR, "Device [%s] has no controls configured", id);
		return false;
	}
	for (auto &p : dev.m_controls) {
		if (!ValidateControl(p.second.m_ccfg, errDescr)) {
			syslog(LOG_ERR, "Device [%s] control [%s] configuration invalid: %s", id, p.first.c_str(), errDescr.c_str());
			return false;
		}
	}
	// every control has its own mqtt topics (named by mqtt_name, which is known only after all the templates are applied);
	// the time stamp of the device is published to the control topic "Time"
	map<string, string> mqttNames; // mqtt_name -> control
	for (auto &p : dev.m_controls) {
		const string &mqttName = p.second.m_ccfg.m_mqttName;
		if (dev.m_timeStamping && (mqttName == "Time")) {
			syslog(LOG_ERR, "Device [%s] control [%s] has mqtt_name [%s] which is used for the time stamp", id, p.first.c_str(), mqttName.c_str());
			return false;
		}
		auto r = mqttNames.insert(make_pair(mqttName, p.first));
		if (!r.second) {
			syslog(LOG_ERR, "Device [%s] controls [%s] and [%s] have the same mqtt_name [%s]", id, r.first->second.c_str(), p.first.c_str(), mqttName.c_str());
			return false;
		}
	}
	return true;
}

//
// Assign device configuration from the loaded configuration file based on dev->m_id
// returns 1 if the device is configured, 0 if it is disabled (its controls are not configured at all), -1 for an error
//
int DrvConfig::GetOWDeviceConfig(OWDeviceData *dev) {
	OWDeviceConfigTemplate tmpl;
	bool found = false;

	try {
		for(auto &p : m_devList) {
			if (std::regex_match(dev->m_id, p->second.m_idTmpl)) {
				syslog(LOG_DEBUG, "Device [%s] matched template [%s]", dev->m_id.c_str(), p->first.c_str());
				DBGLOG(LOG_DEBUG, " controls %zu/%zu", tmpl.m_controlTemplates.size(), p->second.m_controlTemplates.size());
				tmpl = p->second; // saturate tmpl optional values from all sequentially matched template configurations
				DBGLOG(LOG_DEBUG, " after assign controls %zu/%zu", tmpl.m_controlTemplates.size(), p->second.m_controlTemplates.size());
				found = true;
			}
		}
		syslog(LOG_DEBUG, "Collected template for device [%s]", dev->m_id.c_str());
		DumpDeviceTemplate(dev->m_id.c_str(), tmpl);
		if (found && (tmpl.m_disabled.Get() > 0)) {
			syslog(LOG_DEBUG, "Device [%s] is disabled", dev->m_id.c_str());
			return 0;
		}
		*dev = tmpl;
		DumpDeviceConfig(dev->m_id.c_str(), std::cref(*dev));
	} catch (const string &err) {
		syslog(LOG_ERR, "Error populating device %s configuration: %s", dev->m_id.c_str(), err.c_str());
		return -1;
	}
	if (!found) {
		return -1;
	}
	if (!ValidateDevice(dev->m_id.c_str(), std::cref(*dev))) {
		return -1;
	}
	return 1;
}

//
// Debug output of device template config
//
void DrvConfig::DumpDeviceTemplate(const char *id, const OWDeviceConfigTemplate &dp) const {
#if defined(DEBUG_BUILD)
	syslog(LOG_DEBUG, "Device template [%s]", id);
#define DUMP_OPT_INT(s, m, indent) 	syslog(LOG_DEBUG, "  " indent #m "=%s/%s", \
			s.m.Assigned()?to_string(s.m.Get()).c_str():"<NA>", \
			s.m.HasDefault()?to_string(s.m.GetDefault()).c_str():"<NA>");
#define DUMP_OPT_STR(s, m, indent) 	syslog(LOG_DEBUG, "  " indent #m "=%s/%s", \
			s.m.Assigned()?s.m.Get().c_str():"<NA>", \
			s.m.HasDefault()?s.m.GetDefault().c_str():"<NA>");
	DUMP_OPT_STR(dp, m_descr, "");
	DUMP_OPT_INT(dp, m_pollInterval, "");
	DUMP_OPT_INT(dp, m_timeStamping, "");
	DUMP_OPT_INT(dp, m_retries, "");
	DUMP_OPT_INT(dp, m_graceCycles, "");
	DUMP_OPT_INT(dp, m_persist, "");
	DUMP_OPT_INT(dp, m_mqttQoS, "");
	DUMP_OPT_INT(dp, m_mqttRetain, "");
	DUMP_OPT_INT(dp, m_disabled, "");
	for (auto &cp : dp.m_controlTemplates) {
		syslog(LOG_DEBUG, "  Control [%s]", cp.first.c_str());
		DUMP_OPT_STR(cp.second, m_type, "  ");
		DUMP_OPT_STR(cp.second, m_mqttName, "  ");
		DUMP_OPT_STR(cp.second, m_mqttType, "  ");
		DUMP_OPT_INT(cp.second, m_mqttOrder, "  ");
		DUMP_OPT_STR(cp.second, m_mqttMax, "  ");
		DUMP_OPT_STR(cp.second, m_mqttMin, "  ");
		DUMP_OPT_INT(cp.second, m_mqttQoS, "  ");
		DUMP_OPT_INT(cp.second, m_mqttRetain, "  ");
		DUMP_OPT_STR(cp.second, m_mqttUnits, "  ");
		DUMP_OPT_STR(cp.second, m_mqttRoom, "  ");
		DUMP_OPT_INT(cp.second, m_changesOnly, "  ");
		DUMP_OPT_STR(cp.second, m_read, "  ");
		DUMP_OPT_STR(cp.second, m_write, "  ");
		DUMP_OPT_INT(cp.second, m_updateDelay, "  ");
		DUMP_OPT_STR(cp.second, m_initVal, "  ");
		DUMP_OPT_STR(cp.second, m_readFmt, "  ");
		DUMP_OPT_STR(cp.second, m_pubFmt, "  ");
		DUMP_OPT_STR(cp.second, m_recvFmt, "  ");
		DUMP_OPT_STR(cp.second, m_writeFmt, "  ");

		DUMP_OPT_STR(cp.second, m_mult, "  ");
		DUMP_OPT_STR(cp.second, m_div, "  ");
		DUMP_OPT_STR(cp.second, m_offs, "  ");
	}
#endif
}

//
// Debug output of whole config
//
void DrvConfig::DumpConfigTemplate() const {
#if defined(DEBUG_BUILD)
	syslog(LOG_DEBUG, "Loaded config:");
	syslog(LOG_DEBUG, "m_debug=%d", m_debug);
	syslog(LOG_DEBUG, "m_mqttCliId=%s", m_mqttCliId.c_str());
	syslog(LOG_DEBUG, "m_mqttHost=%s", m_mqttHost.c_str());
	syslog(LOG_DEBUG, "m_mqttPort=%d", m_mqttPort);
	syslog(LOG_DEBUG, "m_mqttKeepAlive=%d", m_mqttKeepAlive);
	syslog(LOG_DEBUG, "m_mqttUsername=%s", m_mqttUsername.c_str());
	syslog(LOG_DEBUG, "m_mqttPassword=%s", m_mqttPassword.empty() ? "" : "<hidden>"); // the password itself is never logged
	syslog(LOG_DEBUG, "m_owServer=%s", m_owServer.c_str());
	syslog(LOG_DEBUG, "m_basePath=%s", m_basePath.c_str());
	syslog(LOG_DEBUG, "m_scanMask=%s", m_scanMask.c_str());
	syslog(LOG_DEBUG, "m_topicBase=%s", m_topicBase.c_str());
	syslog(LOG_DEBUG, "m_rescanInterval=%d", m_rescanInterval);
	syslog(LOG_DEBUG, "m_createPath=%d", m_createPath);
	for(auto &p : m_devList) {
		DumpDeviceTemplate(p->first.c_str(), p->second);
	}
#endif
}

//
// Debug output of fully assigned device config
//
void DrvConfig::DumpDeviceConfig(const char *id, const OWDeviceData &dd) const {
#if defined(DEBUG_BUILD)
	syslog(LOG_DEBUG, "Device [%s] config", id);
#define DUMP_INT(s, m, indent) 	syslog(LOG_DEBUG, "  " indent #m "=%d", s.m);
#define DUMP_STR(s, m, indent) 	syslog(LOG_DEBUG, "  " indent #m "=%s", s.m.c_str());
    DUMP_STR(dd, m_descr, "");
	DUMP_INT(dd, m_pollInterval, "");
	DUMP_INT(dd, m_timeStamping, "");
	DUMP_INT(dd, m_retries, "");
	DUMP_INT(dd, m_graceCycles, "");
	DUMP_INT(dd, m_devQoS, "");
	for (auto &cp : dd.m_controls) {
		syslog(LOG_DEBUG, "  Control [%s]", cp.first.c_str());
		const OWControlConfig &cc = cp.second.m_ccfg;
		DUMP_INT(cc, m_type, "  ");
		DUMP_STR(cc, m_mqttName, "  ");
		DUMP_OPT_STR(cc, m_mqttType, "  ");
		DUMP_OPT_INT(cc, m_mqttOrder, "  ");
		DUMP_OPT_STR(cc, m_mqttMax, "  ");
		DUMP_OPT_STR(cc, m_mqttMin, "  ");
		DUMP_INT(cc, m_mqttQoS, "  ");
		DUMP_INT(cc, m_mqttRetain, "  ");
		DUMP_OPT_STR(cc, m_mqttUnits, "  ");
		DUMP_OPT_STR(cc, m_mqttRoom, "  ");
		DUMP_INT(cc, m_changesOnly, "  ");
		DUMP_INT(cc, m_read, "  ");
		DUMP_INT(cc, m_write, "  ");
		DUMP_INT(cc, m_swc, "  ");
		DUMP_STR(cc, m_separateWriteControlName, "  ");
		DUMP_INT(cc, m_updateDelay, "  ");
		DUMP_OPT_STR(cc, m_initVal, "  ");

		DUMP_STR((*cc.m_controlCvt), m_fmtRead, "  ");
		DUMP_STR((*cc.m_controlCvt), m_fmtPubl, "  ");
		DUMP_STR((*cc.m_controlCvt), m_fmtRecv, "  ");
		DUMP_STR((*cc.m_controlCvt), m_fmtWrite, "  ");

		switch(cc.m_type) { //!!!!!
		case ControlCvt::DataType::CDT_INT:
			{
				ControlCvtInt *cdi = (ControlCvtInt*)cc.m_controlCvt.get();
				if (cdi->m_transform) {
					syslog(LOG_DEBUG, "    mult=%d, div=%d, offs=%d", cdi->m_mult, cdi->m_div, cdi->m_offs);
				} else {
					syslog(LOG_DEBUG, "    NO TRANSFORM");
				}
			}
			break;
		case ControlCvt::DataType::CDT_FLOAT:
			{
				ControlCvtFloat *cdf = (ControlCvtFloat*)cc.m_controlCvt.get();
				if (cdf->m_transform) {
					syslog(LOG_DEBUG, "    mult=%.6f, div=%.6f, offs=%.6f", cdf->m_mult, cdf->m_div, cdf->m_offs);
				} else {
					syslog(LOG_DEBUG, "    NO TRANSFORM");
				}
			}
			break;
		default:;
		}
	}
#endif
}
