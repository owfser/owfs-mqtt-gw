//
// owfs<->mqtt gateway/mapper/translator
// configuration reader/parser header
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#pragma once
#include <map>
#include <list>
#include <vector>
#include <string>
#include <jsoncpp/json/json.h>

#include "dev_config.h"
//
// driver configuration
//
class DrvConfig {
public:
	DrvConfig();
	~DrvConfig();

	// instance is the number (from 1) of the configuration among the ones of the process: the default mqtt client id
	// depends on it ("owfs" for the first configuration, "owfs2", "owfs3" etc. for the next ones)
	int Load(const string &cfgFileName, int instance = 1);
	const string& GetCfgFileName() const { return m_cfgFileName; }

	inline bool IsDebug() { return m_debug; }
	inline const string& GetMQTTCliId() { return m_mqttCliId; }
	inline const string& GetMQTTHost() { return m_mqttHost; }
	inline int GetMQTTPort() { return m_mqttPort; }
	inline int GetMQTTKeepAlive() { return m_mqttKeepAlive; }
	// credentials of the mqtt connection: an empty user name means a connection without them, a password needs a user name
	inline const string& GetMQTTUsername() { return m_mqttUsername; }
	inline const string& GetMQTTPassword() { return m_mqttPassword; }
	// TLS of the mqtt connection: it is turned on by CA certificates the broker is verified with (a file, a directory or both)
	inline bool IsMQTTTLS() { return !m_mqttCAFile.empty() || !m_mqttCAPath.empty(); }
	inline const string& GetMQTTCAFile() { return m_mqttCAFile; }
	inline const string& GetMQTTCAPath() { return m_mqttCAPath; }
	// certificate of the client and its key: both or none
	inline const string& GetMQTTCertFile() { return m_mqttCertFile; }
	inline const string& GetMQTTKeyFile() { return m_mqttKeyFile; }
	inline const string& GetMQTTTLSVersion() { return m_mqttTLSVersion; } // empty - the default of libmosquitto
	inline bool IsMQTTTLSInsecure() { return m_mqttTLSInsecure; } // the host name of the broker is not checked against its certificate
	inline int GetMQTTTLSRetries() { return m_mqttTLSRetries; }   // reconnections after a TLS failure before the gateway gives up
	inline const string& GetBasePath() { return m_basePath; }
	inline const string& GetOWServer() { return m_owServer; }
	inline const string& GetScanMask() { return m_scanMask; }
	inline const string& GetTopicBase() { return m_topicBase; }
	inline int GetRescanInterval() { return m_rescanInterval; }
	// "create_path" of a plain file system (it is ignored with owfs_server): the driver creates base path,
	// and missing files of the controls (with the directories of their devices) on write access
	inline bool IsCreatePath() { return m_createPath && m_owServer.empty(); }
	// device ids of the configuration which are names rather than patterns (no regular expression syntax but one '.'
	// at most), in the order of the configuration: the driver knows such devices even when its scan does not find them
	inline const vector<string>& GetExplicitDevices() { return m_explicitIds; }

	int GetOWDeviceConfig(class OWDeviceData *dev); // 1 - configured, 0 - disabled, -1 - configuration error

#if !defined(DEBUG_BUILD)
private:
#endif
	enum RetrieveResult { RR_OK = 1, RR_NOT_FOUND = -1, RR_INVALID = -2 };

	string GetString(const Json::Value & root, const string & id);
	OptVal<string> GetOptString(const Json::Value& root, const string &id);
	OptVal<string> GetOptString(const Json::Value& root, const string &id, const string &defaultVal);

	int GetInt(const Json::Value & root, const string & id);
	OptVal<int> GetOptInt(const Json::Value& root, const string &id);
	OptVal<int> GetOptInt(const Json::Value& root, const string &id, int defaultVal);

	float GetFloat(const Json::Value & root, const string & id);
	OptVal<float> GetOptFloat(const Json::Value& root, const string &id);
	OptVal<float> GetOptFloat(const Json::Value& root, const string &id, float defaultVal);

	// flags ("read", "write"): a string, an integer or a boolean, kept as a string
	OptVal<string> GetOptFlag(const Json::Value& root, const string &id);
	// numbers kept as strings (scaling, mqtt_max, mqtt_min): a string or a number
	OptVal<string> GetOptNumber(const Json::Value& root, const string &id, const string &defaultVal);
	OptVal<string> GetOptNumber(const Json::Value& root, const string &id);
	// text of a scalar value for GetOptFlag() and GetOptNumber(), static: no state of the configuration is used
	static string DoubleText(double v); // the shortest decimal notation which is read back as the same value
	// a string as it is, an integer, a boolean or a real number (the last two if allowed) as text; false for any other value
	static bool ScalarText(const Json::Value &v, bool allowBool, bool allowReal, string &s);

	// checks of the values, static: no state of the configuration is used
	static bool IsValidQoS(int qos);   // MQTT QoS level: 0, 1 or 2
	static bool IsValidFlag(int flag); // integer flag: 0 or 1
	// the device id is a name of a device rather than a pattern for several ones
	static bool IsPlainName(const string &id);

	bool ValidateControl(const OWControlConfig &cctl, string &errDescr) const;
	bool ValidateDevice(const char *id, const OWDeviceData &dev) const;

	void DumpDeviceTemplate(const char *id, const OWDeviceConfigTemplate &dp) const;
	void DumpConfigTemplate() const;
	void DumpDeviceConfig(const char *id, const OWDeviceData &dd) const;

	string m_cfgFileName;
	bool m_debug;
	string m_mqttCliId;
	string m_mqttHost;
	int m_mqttPort;
	int m_mqttKeepAlive;
	string m_mqttUsername;
	string m_mqttPassword;
	string m_mqttCAFile;
	string m_mqttCAPath;
	string m_mqttCertFile;
	string m_mqttKeyFile;
	string m_mqttTLSVersion;
	bool m_mqttTLSInsecure;
	int m_mqttTLSRetries;
	string m_basePath;
	string m_owServer;
	string m_scanMask;
	string m_topicBase;
	int m_rescanInterval;
	bool m_createPath;
	vector<string> m_explicitIds;
	typedef map<string, OWDeviceConfigTemplate> DeviceConfigTemplates;
	typedef list<DeviceConfigTemplates::iterator> DeviceConfigTemplatesList;
	DeviceConfigTemplates m_devices;
	DeviceConfigTemplatesList m_devList; // for sequential scanning

};

