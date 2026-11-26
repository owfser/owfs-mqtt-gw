//
// owfs<->mqtt gateway/mapper/translator
// owfs support header
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#pragma once
#include <string>
#include <memory>
#include <map>
#include <set>
#include <list>
#include <queue>
#include <deque>
#include <regex>
#include <mutex>
#include <condition_variable>
#include <atomic>

#include "owfs_drv_cfg.h"
#include "event_handling.h"

// read buffer of a control value: a text value (up to MAX_TEXT_TXT_LEN chars) fits it with padding and newlines
#define OWFS_VAL_BUF_SIZE 256

enum EOWFSEvtType { EVT_CTL = 1, EVT_DEV, EVT_MQTT };
enum EEvtCtl { ECTL_NONE = 0, ECTL_STOP, ECTL_RESCAN, ECTL_MQTT_RECONNECTED };

class EvtCtl : public GenericEvent<EOWFSEvtType> {
public:
	EvtCtl(enum EEvtCtl ctl, const TPoint when = TClock::now()) : GenericEvent(when) {
		m_ctlType = ctl;
	}
	EvtCtl(enum EEvtCtl ctl, milliseconds after) : GenericEvent(after) {
		m_ctlType = ctl;
	}
	~EvtCtl() noexcept {};

	EEvtCtl GetCtlType() const {
		return m_ctlType;
	}
	static const char *GetCtlTypeName(EEvtCtl c) {
		switch(c) {
		case EEvtCtl::ECTL_NONE: return "ECTL_NONE";
		case EEvtCtl::ECTL_STOP: return "ECTL_STOP";
		case EEvtCtl::ECTL_RESCAN: return "ECTL_RESCAN";
		case EEvtCtl::ECTL_MQTT_RECONNECTED: return "ECTL_MQTT_RECONNECTED";
		}
		return "UNKNOWN";
	}
	const char *GetCtlTypeName() const {
		return GetCtlTypeName(m_ctlType);
	}

private:
	EEvtCtl m_ctlType;
	EOWFSEvtType GetType() const {
		return EVT_CTL;
	}
	const char *GetTypeName() const {
		return "EVT_CTL";
	}
};

class EvtDev : public GenericEvent<EOWFSEvtType> {
public:
	// pollGen is the activation number of the device (OWDeviceData::m_pollGen) at the moment of scheduling
	EvtDev(class OWDeviceData *devData, TPoint when = TClock::now(), bool oneTime = false, unsigned pollGen = 0) : GenericEvent(when) {
		m_devData = devData;
		m_oneTime = oneTime;
		m_pollGen = pollGen;
	}
	EvtDev(class OWDeviceData *devData, milliseconds after, bool oneTime = false, unsigned pollGen = 0) : GenericEvent(after) {
		m_devData = devData;
		m_oneTime = oneTime;
		m_pollGen = pollGen;
	}

	~EvtDev() noexcept {};
   	inline class OWDeviceData *GetDev() {
   		return m_devData;
	}
	inline bool IsOneTime() {
		return m_oneTime;
	}
	inline unsigned GetPollGen() {
		return m_pollGen;
	}

private:
	class OWDeviceData *m_devData;
	bool m_oneTime;
	unsigned m_pollGen;
	EOWFSEvtType GetType() const {
		return EOWFSEvtType::EVT_DEV;
	}
	const char *GetTypeName() const {
		return "EVT_DEV";
	}
};


class EvtMqtt : public GenericEvent<EOWFSEvtType> {
public:
	// create owned copy of mosquitto_message *message
	EvtMqtt(const struct mosquitto_message *message) : GenericEvent(TClock::now()) {
		m_mqttMsg = *message;
		// payload copy is always allocated and NUL-terminated: consumers treat it as a C string
		size_t len = ((message->payload != NULL) && (message->payloadlen > 0)) ? (size_t)message->payloadlen : 0;
		char *buf = new char [len + 1];
		if (len > 0) {
			memcpy(buf, message->payload, len);
		}
		buf[len] = '\0';
		m_mqttMsg.payload = buf;
		m_mqttMsg.payloadlen = (int)len;
		if (message->topic != NULL) {
			size_t l = strlen(message->topic);
			if (l > 0) {
				m_mqttMsg.topic = new char [++l];
				memcpy(m_mqttMsg.topic, message->topic, l);
			} else {
				m_mqttMsg.topic = NULL;
			}
		}
	}
	~EvtMqtt() noexcept {
		delete [] (char*)m_mqttMsg.payload;
		if (m_mqttMsg.topic != NULL) {
			delete [] m_mqttMsg.topic;
		}
	};
	inline struct mosquitto_message *GetMQTT() {
		return &m_mqttMsg;
	}

private:
	struct mosquitto_message m_mqttMsg;
	EOWFSEvtType GetType() const {
		return EOWFSEvtType::EVT_MQTT;
	}
	const char *GetTypeName() const {
		return "EVT_MQTT";
	}
};




class OWControlData {
public:
	OWControlData() {
		m_errCnt = 0;
	}

	class OWDeviceData *m_dev; // uplink
	OWControlConfig m_ccfg;
	int m_errCnt;
	string m_lastVal; // the last value published successfully

	string m_mqttPublishTopic;
	string m_owfsReadFName;

	string m_mqttListenTopic;
	string m_owfsWriteFName;

	string m_mqttErrorTopic;
};


class OWDeviceData {
public:
	// a device which is not configured (configuration error, disabled) is kept too, so all its fields have defined values
	OWDeviceData(const string &id) : m_id(id), m_pollInterval(0), m_timeStamping(0), m_retries(0), m_graceCycles(0), m_persist(0), m_devQoS(0),
		m_existance(DEV_ABSENT), m_rescanCount(0), m_pollGen(0), m_error(0), m_inMQTT(false), m_republish(false), m_verifyFailed(false) {};
	virtual ~OWDeviceData() {};
	inline OWDeviceData& operator=(const OWDeviceConfigTemplate& v) { // create from template
		m_descr = v.m_descr.Get();
		size_t tpos;
		if (m_descr.empty()) {
			m_descr = m_id;
		} else if ((tpos = m_descr.find('%')) != string::npos) { // subst with device id
			m_descr.replace(tpos, 1, m_id);
		}
		m_pollInterval = v.m_pollInterval.Get();
		m_timeStamping = v.m_timeStamping.Get();
		m_retries = v.m_retries.Get();
		m_graceCycles = v.m_graceCycles.Get();
		m_persist = v.m_persist.Get();
		m_devQoS = 0;
		for (auto &cp : v.m_controlTemplates) {
			try {
				m_controls[cp.first].m_ccfg = cp.second;
			} catch (const string &err) { // configuration errors of a control are reported with its name
				throw string("control [") + cp.first + "]: " + err;
			}
			if (m_controls[cp.first].m_ccfg.m_mqttName.length() == 0) {
				m_controls[cp.first].m_ccfg.m_mqttName = cp.first; // control's mqtt_name is to be equal to control name by default
			}
			if (!cp.second.m_mqttQoS.Assigned() && v.m_mqttQoS.HasValue()) { // mqtt_qos of the control has priority over mqtt_qos of the device
				m_controls[cp.first].m_ccfg.m_mqttQoS = v.m_mqttQoS.Get();
			}
			if (!cp.second.m_mqttRetain.Assigned() && v.m_mqttRetain.HasValue()) { // the same for mqtt_retain
				m_controls[cp.first].m_ccfg.m_mqttRetain = (v.m_mqttRetain.Get() > 0);
			}
			// QoS of the device topics (meta, time stamp) is the highest one of its controls
			if (m_controls[cp.first].m_ccfg.m_mqttQoS > m_devQoS) {
				m_devQoS = m_controls[cp.first].m_ccfg.m_mqttQoS;
			}
		}
		m_rescanCount = 0;
		m_existance = DEV_ABSENT;
		m_error = 0;
		return *this;
	}

	// config based
	string m_id; // id is a key in outer map
	string m_descr;
	int m_pollInterval;
	int m_timeStamping;
	int m_retries;
	int m_graceCycles;
	int m_persist;
	int m_devQoS;

	// live data
	enum { 	DEV_ABSENT = 0, // previously initialized but disappeared
			DEV_NEW, 		// just added
			DEV_WORKING,    // working
			DEV_CFG_ERROR,	// configuration error (no access anyfurther
			DEV_ERROR, 		// was not able to initialize
			DEV_DISABLED	// disabled by the configuration: ignored, its controls are not configured
	} m_existance;
	long m_rescanCount;
	unsigned m_pollGen; // activation number: poll events scheduled during previous activations are stale
	steady_clock::time_point m_lastReportTime;
	string m_mqttTimeTopic;
	int m_error;
	string m_errorMsg;
	// the device is published: its topics are in the broker and its commands are subscribed. A device is published by its first
	// activation, a "persist" one - as soon as the driver knows it; it stays published (with errors while it is not working)
	// till the driver stops
	bool m_inMQTT;
	bool m_republish;  // the values are to be published by the next poll even if they are not changed (after mqtt reconnection)
	bool m_verifyFailed; // the failure of the verification has been logged already: its repetitions are logged for debugging only

	map<string, OWControlData> m_controls;
	list<pair<string, string>> m_mqttParams;

};


class OWFSDriver : public MQTTCallbackInterface, public EventProcessor<EOWFSEvtType> {
public:
	enum DevAddResult { DEV_CFG_ERR = -1, DEV_EXISTS = 0, DEV_ADDED = 1, DEV_DISABLED = 2 };
	OWFSDriver(class DrvConfig& c, MQTTConnector &mqttcli, int pollIntervalMs = 3000) : EventProcessor(pollIntervalMs), m_scanCount(0), m_drvCfg(c), m_mqttCli(mqttcli),
		m_mqttLost(false) {}
	virtual ~OWFSDriver() {}

	void EnqueueCtl(EEvtCtl c, milliseconds after = milliseconds(0));
	void EnqueueCtl(EEvtCtl c, TPoint t);
	void EnqueueMQTTData(const struct mosquitto_message *mmsg);
	void EnqueueDevData(class OWDeviceData *devData, milliseconds after = milliseconds(0), bool oneTime = false);
	void EnqueueDevData(class OWDeviceData *devData, TPoint t, bool oneTime = false);
	void ScheduleRescan(TPoint scanStart); // next rescan in rescan_interval after the start of the current one
	void Mainloop();

	void SetupControls(OWDeviceData *dev);
	int ActivateDevice(OWDeviceData *dev);
	DevAddResult AddDevice(const string &id, OWDeviceData **devP = NULL);
	OWDeviceData* FindDevice(const string &id);
	//
	// The device stops working. If clearMQTT is false (a failure, "err" tells its kind for the log), a published device stays
	// published: its commands stay subscribed, and every control gets the error of its access mode (see AccessError()).
	// If clearMQTT is true (the driver stops), all the topics of a published device but the time stamp are removed
	//
	void DeactivateDevice(OWDeviceData *dp, const char *err, bool clearMQTT);
	// error of a control of a device which is not working, by the access mode of the control: "r", "w" or "rw"
	static const char *AccessError(const OWControlConfig &cc);
	// publish a device which is not working: meta topics, errors of the controls, subscriptions to the commands
	void PublishInactive(OWDeviceData *dev);
	//
	// Verify (with init) and activate a device which is new or not working; the failure is logged as an error once,
	// its repetitions (the same device fails again without having worked) - for debugging only.
	// A "persist" device which is not published yet gets published even if it can not be activated
	//
	bool TryActivate(OWDeviceData *dev);
	//
	// A device given by name in the configuration (see DrvConfig::GetExplicitDevices()) which is not found by the scan.
	// A driver which creates controls processes it the way it processes a found one; otherwise the device is just made
	// known to the driver: its configuration errors are reported, and a "persist" device is published as not working
	//
	void ProcessNamedDevice(const string &id);
	// 1 if the value is published, 0 if it is not changed, 2 if it is not published (to be repeated by the next poll), -1 for invalid data
	int UpdateInMQTT(OWDeviceData *dp, OWControlData &cd, const string &fname, const char *newData);
	void PollDevice(OWDeviceData *dp, bool oneTime = false);
	void ProcessMessage(struct mosquitto_message *message);
	void Subscribe(const string &topic, const char*, OWControlData *cp);
	void Unsubscribe(const string &topic);
	void RestoreMQTT(); // restore topics and subscriptions of the devices after mqtt reconnection


	//
	// Initialize owfs acsess procedures
	//
	virtual int Init() = 0;

	//
	// owfs access common for all drivers: retries, logging and results. Every attempt is a single call of the driver
	// (see AccessOnce() etc. below), at least one attempt is made whatever the retries are
	//

	//
	// Check if given device controls are accessible. If init==true and control's m_initVal is set then write init value to a control
	// returns 1 for success, -1 if a control is not accessible or its init value can not be written
	//
	virtual int VerifyControls(OWDeviceData *dev, bool init = false);
	//
	// read string value of given owfs device control with several retries
	// returns the number of bytes read (>0), -1 if the control is not accessible (disappeared), -2 for read error,
	// 0 if the control has no value yet (only when the driver creates controls, see CreatesControls())
	//
	virtual	int ReadControl(const char *fname, char *buf, size_t bufLen, int retries = 1);
	//
	// read the value of a control by ReadControl() into buf of size bytes (OWFS_VAL_BUF_SIZE): the value is NUL-terminated,
	// trailing newlines are stripped. A value which fills the buffer may be truncated: it is used as it is, with a warning.
	// returns ReadControl() result: the number of bytes read, -1 if the control is not accessible, -2 for read error
	//
	int ReadValue(const string &fname, char *buf, size_t size, int retries);
	//
	// Write given val into owfs control fname with several retries; the failures are logged with logLevel
	// returns 1 for success, -1 if the control is not accessible (disappeared), -2 for write error
	//
	virtual int WriteControl(const char *fname, const char *val, int retries = 1, int logLevel = LOG_ERR);
	//
	// scan owfs base path and reconsile internal set of devices with current owfs state (for recently appeared and disappeated devices)
	//
	virtual int Rescan();
	//
	// process an entry of owfs base path found by ScanBasePath(): add, verify and activate a new or reappeared device;
	// the entry may be given as a full path
	//
	void ProcessDirEntry(const char *entry);


	// implementation of MQTTCallbackInterface interface
    virtual void OnConnect(int rc);
    virtual void OnDisconnect(int rc);
    virtual void OnMessage(const struct mosquitto_message *message);
    virtual void OnSubscribe(int mid, int qos_count, const int *granted_qos);

#if !defined(DEBUG_BUILD)
protected:
#endif
	int m_scanCount;
	DrvConfig& m_drvCfg;
	MQTTConnector &m_mqttCli;
	map<const string, shared_ptr<OWDeviceData>> m_devPool; // a set of configured devices
	map<const string, OWControlData *> m_subscrPool; // map of subscribed topics to respective devices controls
	set<string> m_scanFound; // devices found by the current scan
	std::atomic<bool> m_mqttLost; // the connection has been closed since the last connection: set and checked by mqtt callbacks

protected:
	//
	// Single attempts of owfs access implemented by drivers. Error codes are driver specific, ErrorText() describes them.
	// The failure of an attempt is logged by its caller, which knows whether it is a repetition of a failure logged before;
	// what a driver logs about the failure on its own (e.g. a directory it can not create) is logged with logLevel
	//
	virtual int AccessOnce(const char *fname, bool forWrite, int logLevel) = 0; // 0 if the control is accessible, otherwise error code
	virtual int ReadOnce(const char *fname, char *buf, size_t bufLen) = 0;      // number of bytes read (>0), otherwise error code
	virtual int WriteOnce(const char *fname, const char *val, size_t len, int logLevel) = 0; // >=0 for success, <0 error code
	virtual int ScanBasePath() = 0;            // ProcessDirEntry() for every entry of base path; <0 on error (logged by the driver)
	virtual const char *ErrorText(int rc) = 0; // description of an error code of the calls above
	//
	// The driver creates a missing control on write access to it (FS driver with "create_path"). Then:
	//  - write access to a control is checked before the read one, so a read/write control is created and can be read;
	//  - a control with no data (0 from ReadOnce()) has no value yet: it is not published, and it is not an error
	//
	virtual bool CreatesControls() const { return false; }

	bool CheckControl(const string &path, bool forWrite, int retries, int logLevel); // AccessOnce() with retries, failures are logged with logLevel
};

