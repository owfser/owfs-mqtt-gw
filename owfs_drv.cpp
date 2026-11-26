//
// owfs<->mqtt gateway/mapper/translator
// owfs support modules
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#include <chrono>
#include <stdio.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <fnmatch.h>
#include <unistd.h>

using namespace std;

#include <mosquittopp.h>

#include "common_defs.h"
#include "file_logger.h"
#include "dev_config.h"
#include "owfs_drv_cfg.h"
#include "mqtt_iface.h"
#include "owfs_drv.h"

USED static char s_RCSVersion[] = "$Id: owfs_drv.cpp 576 2026-11-21 19:05:23Z maxwolf $";


void OWFSDriver::EnqueueCtl(EEvtCtl c, milliseconds after) {
	syslog(LOG_DEBUG, "Schedule Ctl event %s(%d) after {%lld} msec", EvtCtl::GetCtlTypeName(c), c, (long long)after.count());
	Enqueue(unique_ptr<GenericEvent<EOWFSEvtType>>(new EvtCtl(c, after)));
}

void OWFSDriver::EnqueueCtl(EEvtCtl c, TPoint t) {
	syslog(LOG_DEBUG, "Schedule Ctl event %s(%d) at {%lld} msec", EvtCtl::GetCtlTypeName(c), c, TP2MSEC(t));
	Enqueue(unique_ptr<GenericEvent<EOWFSEvtType>>(new EvtCtl(c, t)));
}

void OWFSDriver::EnqueueMQTTData(const struct mosquitto_message *mmsg) {
	Enqueue(unique_ptr<GenericEvent<EOWFSEvtType>>(new EvtMqtt(mmsg)));
}

void OWFSDriver::EnqueueDevData(class OWDeviceData *devData, milliseconds after, bool oneTime) {
	syslog(LOG_DEBUG, "Schedule Dev [%s] after {%lld} msec%s", devData->m_id.c_str(), (long long)after.count(), oneTime?" once":" with repetition");
	Enqueue(unique_ptr<GenericEvent<EOWFSEvtType>>(new EvtDev(devData, after, oneTime, devData->m_pollGen)));
}

void OWFSDriver::EnqueueDevData(class OWDeviceData *devData, TPoint t, bool oneTime) {
	syslog(LOG_DEBUG, "Schedule Dev [%s] at {%lld} msec%s", devData->m_id.c_str(), TP2MSEC(t), oneTime?" once":" with repetition");
	Enqueue(unique_ptr<GenericEvent<EOWFSEvtType>>(new EvtDev(devData, t, oneTime, devData->m_pollGen)));
}

void OWFSDriver::ScheduleRescan(TPoint scanStart) {
	EnqueueCtl(EEvtCtl::ECTL_RESCAN, scanStart + milliseconds(m_drvCfg.GetRescanInterval()));
}

void OWFSDriver::Mainloop() {
	unique_ptr<GenericEvent<EOWFSEvtType>> ep;
	bool finish = false;

	syslog(LOG_NOTICE, "OWFSDriver started for %s", this->m_drvCfg.GetBasePath().c_str());
	m_scanCount = 0;
	do {
		syslog(LOG_DEBUG, "mainloop by {%lld}", NOWMSEC);
		ep = WaitForNextEvent();
		if (ep) {
			// do it
			DBGLOG(LOG_DEBUG, "mainloop do %s(%d)", ep->TypeName(), ep->Type());
			switch(ep->Type()) {
			case EOWFSEvtType::EVT_CTL:
				{
    				auto cep = dynamic_unique_ptr_cast<EvtCtl, GenericEvent<EOWFSEvtType>>(std::move(ep));
    				syslog(LOG_DEBUG, "mainloop got ctl %s(%d)", cep->GetCtlTypeName(), cep->GetCtlType());
    				switch(cep->GetCtlType()) {
    				case EEvtCtl::ECTL_STOP:
    					finish = true;
    					break;
    				case EEvtCtl::ECTL_RESCAN:
    					Rescan();
    					break;
    				case EEvtCtl::ECTL_MQTT_RECONNECTED:
    					RestoreMQTT();
    					break;
    				case EEvtCtl::ECTL_NONE:
    				default:
    					;
    				}
    				DBGLOG(LOG_DEBUG, "mainloop done %s(%d)", cep->TypeName(), cep->Type());
				}
				break;
			case EOWFSEvtType::EVT_DEV:
				{
					auto dep = dynamic_unique_ptr_cast<EvtDev, GenericEvent<EOWFSEvtType>>(std::move(ep));
					OWDeviceData *dp = dep->GetDev();
					if (dep->GetPollGen() != dp->m_pollGen) {
						// scheduled before the latest activation of the device: its polling chain has been replaced by a new one
						syslog(LOG_DEBUG, "mainloop dropped stale dev %s event", dp->m_id.c_str());
					} else {
						syslog(LOG_DEBUG, "mainloop got dev %s event", dp->m_id.c_str());
						PollDevice(dp, dep->IsOneTime());
					}
    				DBGLOG(LOG_DEBUG, "mainloop done %s(%d)", dep->TypeName(), dep->Type());
				}
				break;
			case EOWFSEvtType::EVT_MQTT:
				{
					auto mep = dynamic_unique_ptr_cast<EvtMqtt, GenericEvent<EOWFSEvtType>>(std::move(ep));
					struct mosquitto_message *mp = mep->GetMQTT();
					syslog(LOG_DEBUG, "mainloop got mqtt %s event", mp->topic);
					ProcessMessage(mp);
    				DBGLOG(LOG_DEBUG, "mainloop done %s(%d)", mep->TypeName(), mep->Type());
				}
				break;
			}
			// ep is empty here
		}
	} while (!finish);

	syslog(LOG_INFO, "OWFSDriver mainloop finished");
	for (auto &p : m_devPool) {
		if (p.second->m_inMQTT) { // disabled devices and the ones which have never been published have nothing to remove
			DeactivateDevice(p.second.get(), NULL, true);
		}
	}
	syslog(LOG_NOTICE, "OWFSDriver for %s stopped", this->m_drvCfg.GetBasePath().c_str());
}

void OWFSDriver::SetupControls(OWDeviceData *dev) {
	string ct = m_drvCfg.GetTopicBase() + dev->m_id;
	string ctm;

	syslog(LOG_INFO, "Setting up device [%s] controls", dev->m_id.c_str());
	if (!dev->m_descr.empty()) {
		dev->m_mqttParams.emplace_back(ct + string("/meta/name"), dev->m_descr);
	}
	ct.append("/controls/");
	if (dev->m_timeStamping) {
		dev->m_mqttTimeTopic = ct + "Time";
	}
	for (auto &cp : dev->m_controls) {
		cp.second.m_dev = dev;
		cp.second.m_errCnt = 0;
		cp.second.m_lastVal.clear();
		// every control has its error topic: a published device which is not working shows the errors of all its controls
		cp.second.m_mqttErrorTopic = ct + cp.second.m_ccfg.m_mqttName + string("/meta/error");
		if (cp.second.m_ccfg.m_read) {
			cp.second.m_owfsReadFName = m_drvCfg.GetBasePath();
			cp.second.m_owfsReadFName.append("/").append(dev->m_id).append("/").append(cp.first);
			cp.second.m_mqttPublishTopic = ct + cp.second.m_ccfg.m_mqttName;
			DBGLOG(LOG_DEBUG, " control rd owfs %s to mqtt %s", cp.second.m_owfsReadFName.c_str(), cp.second.m_mqttPublishTopic.c_str());
		}
		if (cp.second.m_ccfg.m_write) {
			cp.second.m_owfsWriteFName = m_drvCfg.GetBasePath();
			cp.second.m_owfsWriteFName.append("/").append(dev->m_id).append("/");
			if (cp.second.m_ccfg.m_separateWriteControlName.length() != 0) {
				cp.second.m_owfsWriteFName.append(cp.second.m_ccfg.m_separateWriteControlName);
			} else {
				cp.second.m_owfsWriteFName.append(cp.first);
			}
			cp.second.m_mqttListenTopic = ct + cp.second.m_ccfg.m_mqttName + "/on";
			DBGLOG(LOG_DEBUG, " control wr mqtt %s to owfs %s", cp.second.m_mqttListenTopic.c_str(), cp.second.m_owfsWriteFName.c_str());
		}
		ctm = ct + cp.second.m_ccfg.m_mqttName + string("/meta/");
		if (cp.second.m_ccfg.m_read && !cp.second.m_ccfg.m_write) {
			dev->m_mqttParams.emplace_back(ctm + "readonly", "1");
		}
		if (cp.second.m_ccfg.m_mqttType.Assigned()) {
			dev->m_mqttParams.emplace_back(ctm + "type", cp.second.m_ccfg.m_mqttType.Get());
		}
		if (cp.second.m_ccfg.m_mqttUnits.Assigned()) {
			dev->m_mqttParams.emplace_back(ctm + "units", cp.second.m_ccfg.m_mqttUnits.Get());
		}
		if (cp.second.m_ccfg.m_mqttOrder.Assigned()) {
			dev->m_mqttParams.emplace_back(ctm + "order", std::to_string(cp.second.m_ccfg.m_mqttOrder.Get()));
		}
		if (cp.second.m_ccfg.m_mqttMax.Assigned()) {
			dev->m_mqttParams.emplace_back(ctm + "max", cp.second.m_ccfg.m_mqttMax.Get());
		}
		if (cp.second.m_ccfg.m_mqttMin.Assigned()) {
			dev->m_mqttParams.emplace_back(ctm + "min", cp.second.m_ccfg.m_mqttMin.Get());
		}
		if (cp.second.m_ccfg.m_mqttRoom.Assigned()) {
			dev->m_mqttParams.emplace_back(ctm + "room", cp.second.m_ccfg.m_mqttRoom.Get());
		}
	}
#if defined(DEBUG_BUILD)
	DBGLOG(LOG_DEBUG, "Device [%s] got %zu mqtt params:", dev->m_id.c_str(), dev->m_mqttParams.size());
	for (auto &mp : dev->m_mqttParams) {
		DBGLOG(LOG_DEBUG, " %s <= %s", mp.first.c_str(), mp.second.c_str());
	}
#endif
}

//
// Number of attempts of owfs access for the given retries: at least one attempt is made
//
static inline int Attempts(int retries) {
	return (retries > 0) ? retries : 1;
}

//
// Check that a control path is accessible, with up to retries attempts.
// Every attempt is independent: a failed one does not affect the result of the next one.
//
bool OWFSDriver::CheckControl(const string &path, bool forWrite, int retries, int logLevel) {
	const char *dir = forWrite ? "wr" : "rd";
	for (int i = Attempts(retries); i > 0; --i) {
		int rc = AccessOnce(path.c_str(), forWrite, logLevel);
		if (rc == 0) {
			DBGLOG(LOG_DEBUG, " control %s owfs [%s] check - ok", dir, path.c_str());
			return true;
		}
		syslog(logLevel, " control %s owfs [%s] access error (%d): %s", dir, path.c_str(), rc, ErrorText(rc));
	}
	return false;
}

//
// Every control is checked on its own: its read and write paths have to be accessible, and the init value
// (if requested) has to be written. Nothing is carried over from the previous control or attempt.
// Access errors and failed writes of the init value of a device whose failure has been logged already (see TryActivate())
// are logged for debugging only.
//
int OWFSDriver::VerifyControls(OWDeviceData *dev, bool init) {
	const int errLevel = dev->m_verifyFailed ? LOG_DEBUG : LOG_ERR;
	syslog(dev->m_verifyFailed ? LOG_DEBUG : LOG_INFO, "Verifying device [%s] controls", dev->m_id.c_str());
	for (auto &cp : dev->m_controls) {
		OWControlData &cd = cp.second;
		// a driver which creates controls does it by the check of write access, so it goes first: the control can be read then
		const bool writeFirst = cd.m_ccfg.m_write && CreatesControls();
		if (writeFirst && !CheckControl(cd.m_owfsWriteFName, true, dev->m_retries, errLevel)) {
			return -1;
		}
		if (cd.m_ccfg.m_read && !CheckControl(cd.m_owfsReadFName, false, dev->m_retries, errLevel)) {
			return -1;
		}
		if (!cd.m_ccfg.m_write) {
			continue;
		}
		if (!writeFirst && !CheckControl(cd.m_owfsWriteFName, true, dev->m_retries, errLevel)) {
			return -1;
		}
		// separate switched controls do not support initialization
		if (init && cd.m_ccfg.m_initVal.Assigned() && (cd.m_ccfg.m_swc == ControlCvt::SeparateWriteControl::SWC_NONE)) {
			const string &v = cd.m_ccfg.m_initVal.Get();
			if (WriteControl(cd.m_owfsWriteFName.c_str(), v.c_str(), dev->m_retries, errLevel) < 0) {
				syslog(errLevel, " control wr owfs [%s] write init error", cd.m_owfsWriteFName.c_str());
				return -1;
			}
			syslog(LOG_DEBUG, " control [%s] initialized with [%s]", cd.m_owfsWriteFName.c_str(), v.c_str());
		}
	}
	DBGLOG(LOG_DEBUG, "Device [%s] controls are all ok", dev->m_id.c_str());
	return 1;
}

//
// Publish to corresponding mqtt topics and activate mqtt subscribtion (if any). Failures of publishing and subscription
// are not checked: they happen without mqtt connection, and RestoreMQTT() repeats all of them after the reconnection
//
int OWFSDriver::ActivateDevice(OWDeviceData *dev) {
	syslog(LOG_NOTICE, "Activating device [%s]", dev->m_id.c_str());
	++dev->m_pollGen; // poll events scheduled during previous activations become stale
	dev->m_inMQTT = true;
	for (auto &p: dev->m_mqttParams) {
		DBGLOG(LOG_DEBUG, " publish [%s] <= [%s]", p.first.c_str(), p.second.c_str());
		m_mqttCli.Publish(NULL, p.first, p.second, dev->m_devQoS, true);
	}
	bool genPoll = false;
	for (auto &cp : dev->m_controls) {
		if (!cp.second.m_mqttListenTopic.empty()) {
			Subscribe(cp.second.m_mqttListenTopic, cp.first.c_str(), &(cp.second));
		}
		if (!cp.second.m_mqttErrorTopic.empty()) {
			DBGLOG(LOG_DEBUG, " clear error topic [%s]", cp.second.m_mqttErrorTopic.c_str());
			m_mqttCli.Publish(NULL, cp.second.m_mqttErrorTopic, {}, cp.second.m_ccfg.m_mqttQoS, true); // clear error topic (as persistent)
		}
		if (!cp.second.m_owfsReadFName.empty()) {
			DBGLOG(LOG_DEBUG, " polling event requested for [%s]", cp.second.m_owfsReadFName.c_str());
			genPoll = true;
		}
	}
	if (genPoll) {
		EnqueueDevData(dev, milliseconds(100));
	}
	return 1;
}

OWFSDriver::DevAddResult OWFSDriver::AddDevice(const string &id, OWDeviceData **devP) {
	OWFSDriver::DevAddResult rc = OWFSDriver::DEV_CFG_ERR;
	shared_ptr<OWDeviceData> dev;
	decltype(m_devPool)::iterator dp;

	if ((dp = m_devPool.find(id)) == m_devPool.end()) {
		dev = make_shared<OWDeviceData>(id);
		int cfgRc = m_drvCfg.GetOWDeviceConfig(dev.get());
		if (cfgRc < 0) {
			DBGLOG(LOG_DEBUG, "Adding device [%s] failed due to misconfig", id.c_str());
			if (devP != NULL) {
				m_devPool[dev->m_id] = dev;
				*devP = dev.get();
			}
			return DEV_CFG_ERR;
		}
		if (cfgRc == 0) { // disabled: kept without controls, so that the next scans skip it at once
			dev->m_existance = OWDeviceData::DEV_DISABLED;
			m_devPool[dev->m_id] = dev;
			if (devP != NULL) {
				*devP = dev.get();
			}
			return DEV_DISABLED;
		}
		m_devPool[dev->m_id] = dev;
		DBGLOG(LOG_DEBUG, "Adding device [%s] succeeded", id.c_str());
		SetupControls(dev.get());
		if (devP != NULL) {
			*devP = dev.get();
		}
		dev->m_existance = OWDeviceData::DEV_NEW;
		rc = DEV_ADDED;
	} else {
		dev = dp->second;
		DBGLOG(LOG_DEBUG, "Adding device [%s] skipped as already existing", id.c_str());
		if (devP != NULL) {
			*devP = dev.get();
		}
		rc = DEV_EXISTS;
	}
	return rc;
}

OWDeviceData* OWFSDriver::FindDevice(const string &id) {
	decltype(m_devPool)::iterator dp;
	if ((dp = m_devPool.find(id)) == m_devPool.end()) {
		DBGLOG(LOG_DEBUG, "Searching for device %s failed", id.c_str());
		return NULL;
	} else {
		return dp->second.get();
	}
}


const char *OWFSDriver::AccessError(const OWControlConfig &cc) {
	return cc.m_read ? (cc.m_write ? "rw" : "r") : "w";
}

void OWFSDriver::PublishInactive(OWDeviceData *dev) {
	dev->m_inMQTT = true;
	for (auto &p: dev->m_mqttParams) {
		DBGLOG(LOG_DEBUG, " publish [%s] <= [%s]", p.first.c_str(), p.second.c_str());
		m_mqttCli.Publish(NULL, p.first, p.second, dev->m_devQoS, true);
	}
	for (auto &cp : dev->m_controls) {
		if (!cp.second.m_mqttListenTopic.empty()) { // a command makes the driver try to activate the device
			Subscribe(cp.second.m_mqttListenTopic, cp.first.c_str(), &(cp.second));
		}
		const char *err = AccessError(cp.second.m_ccfg);
		DBGLOG(LOG_DEBUG, " publish error [%s] <= [%s]", cp.second.m_mqttErrorTopic.c_str(), err);
		m_mqttCli.Publish(NULL, cp.second.m_mqttErrorTopic, err, cp.second.m_ccfg.m_mqttQoS, true);
	}
}

void OWFSDriver::DeactivateDevice(OWDeviceData *dev, const char *err, bool clearMQTT) {
	syslog(LOG_NOTICE, "Deactivating device [%s] (%s/%d)", dev->m_id.c_str(), err?err:"", clearMQTT);
	dev->m_existance = OWDeviceData::DEV_ABSENT;
	if (!dev->m_inMQTT) {
		return; // it has never been published: there is nothing to change in mqtt
	}
	if (!clearMQTT) {
		for (auto &cp : dev->m_controls) {
			const char *accessErr = AccessError(cp.second.m_ccfg);
			DBGLOG(LOG_DEBUG, " publish error [%s] <= [%s]", cp.second.m_mqttErrorTopic.c_str(), accessErr);
			m_mqttCli.Publish(NULL, cp.second.m_mqttErrorTopic, accessErr, cp.second.m_ccfg.m_mqttQoS, true);
		}
	} else {
		for (auto &cp : dev->m_controls) {
			if (!cp.second.m_mqttListenTopic.empty()) {
				Unsubscribe(cp.second.m_mqttListenTopic);
			}
		}
		syslog(LOG_DEBUG, " removing mqtt topics related to [%s]", dev->m_id.c_str());
		dev->m_inMQTT = false;
		for (auto &p: dev->m_mqttParams) {
			DBGLOG(LOG_DEBUG, " publish [%s] <= NONE", p.first.c_str());
			m_mqttCli.Publish(NULL, p.first, {}, dev->m_devQoS, true);
		}
		for (auto &cp : dev->m_controls) {
			if (!cp.second.m_mqttPublishTopic.empty()) {
				DBGLOG(LOG_DEBUG, " publish [%s] <= NONE", cp.second.m_mqttPublishTopic.c_str());
				m_mqttCli.Publish(NULL, cp.second.m_mqttPublishTopic, {}, cp.second.m_ccfg.m_mqttQoS, true);
			}
			if (!cp.second.m_mqttErrorTopic.empty()) {
				DBGLOG(LOG_DEBUG, " publish [%s] <= NONE", cp.second.m_mqttErrorTopic.c_str());
				m_mqttCli.Publish(NULL, cp.second.m_mqttErrorTopic, {}, cp.second.m_ccfg.m_mqttQoS, true);
			}
		}
	}
}

//
// Check for changes and publish. The value is compared with the last one published successfully, so a value which has
// not been published (no mqtt connection) is published by the next poll. All the values of a device are published
// while it is marked for republishing (see RestoreMQTT())
//
int OWFSDriver::UpdateInMQTT(OWDeviceData *dp, OWControlData &cd, const string &fname, const char *newData) {
  const char *newVal = NULL;
	if (!cd.m_ccfg.m_controlCvt->SetFromRead(newData)) {
		return -1; // invalid data
	}
	newVal = cd.m_ccfg.m_controlCvt->GetToPublish();

	if (!cd.m_ccfg.m_changesOnly || dp->m_republish || (strcmp(newVal, cd.m_lastVal.c_str()) != 0)) {
		syslog(LOG_DEBUG, "Publishing [%s] to [%s]", newVal, cd.m_mqttPublishTopic.c_str());
		int rc = m_mqttCli.Publish(NULL, cd.m_mqttPublishTopic, newVal, cd.m_ccfg.m_mqttQoS, cd.m_ccfg.m_mqttRetain);
		if (rc != MOSQ_ERR_SUCCESS) { // not an error of the device: the connection loss is logged by the mqtt client
			syslog(LOG_DEBUG, "Publishing to [%s] failed (%d), to be repeated by the next poll", cd.m_mqttPublishTopic.c_str(), rc);
			return 2;
		}
		cd.m_lastVal = newVal;
		return 1;
	} else {
		return 0;
	}

}


//
// Every attempt reads the control anew. When all of them have failed, one more access check tells
// a disappeared control from a read error
//
int OWFSDriver::ReadControl(const char *fname, char *buf, size_t bufLen, int retries) {
	int rc = 0;

	syslog(LOG_DEBUG, "Reading control [%s]", fname);
	for (int i = Attempts(retries); i > 0; --i) {
		if ((rc = ReadOnce(fname, buf, bufLen)) > 0) {
			syslog(LOG_DEBUG, "Control [%s] data read: [%.*s] (%d bytes)", fname, rc, buf, rc);
			return rc;
		}
		if ((rc == 0) && CreatesControls()) { // created by the driver and not written yet
			syslog(LOG_DEBUG, "Control [%s] is empty: no value yet", fname);
			return 0;
		}
		syslog(LOG_DEBUG, "Error reading control [%s], retries %d, (%d): %s", fname, i, rc, ErrorText(rc));
	}
	if ((rc = AccessOnce(fname, false, LOG_DEBUG)) != 0) { // like the failures of the read attempts above
		syslog(LOG_DEBUG, "Control [%s] is not accessible (%d): %s", fname, rc, ErrorText(rc));
		return -1;
	}
	return -2;
}

int OWFSDriver::ReadValue(const string &fname, char *buf, size_t size, int retries) {
	int len = ReadControl(fname.c_str(), buf, size - 1, retries);
	if (len < 0) {
		return len;
	}
	if ((size_t)len == size - 1) {
		syslog(LOG_WARNING, "Control [%s] value fills the whole read buffer (%d bytes) and may be truncated", fname.c_str(), len);
	}
	buf[len] = '\0';
	while ((len >= 1) && (buf[len - 1] == '\n')) {
		buf[--len] = '\0';
	}
	return len;
}

void OWFSDriver::PollDevice(OWDeviceData *dp, bool oneTime) {
	TPoint readT = NOW;
	char data[OWFS_VAL_BUF_SIZE];
	int dataLen = -1;
	bool updated = false;
	bool published = true; // all the publications of the poll have succeeded

	if (dp->m_existance != OWDeviceData::DEV_WORKING) {
		syslog(LOG_DEBUG, "Skip polling owfs device [%s] as non-active", dp->m_id.c_str());
		return;
	}
	syslog(LOG_DEBUG, "Polling owfs device [%s]", dp->m_id.c_str());
	for (auto &p : dp->m_controls) {
		if (p.second.m_ccfg.m_read) {
			string &fname = p.second.m_owfsReadFName;
			if ((dataLen = ReadValue(fname, &data[0], sizeof(data), p.second.m_dev->m_retries)) < 0) {
				if (dataLen == -1) {
					syslog(LOG_ERR, "Device [%s] control [%s] disappeared. Deactivate lost device.", dp->m_id.c_str(), fname.c_str());
					DeactivateDevice(dp, "r", false);
					return;
				} else {
					syslog(LOG_ERR, "Device %s control [%s] read failed. Deactivate erroneous device.", dp->m_id.c_str(), fname.c_str());
					DeactivateDevice(dp, "r", false);
					return;
				}
			}
			if ((dataLen == 0) && CreatesControls()) {
				continue; // no value yet: nothing to publish, and it is not an error of the device
			}
			switch (UpdateInMQTT(dp, p.second, fname, &data[0])) {
			case 1:
				dp->m_lastReportTime = readT;
				updated = true;
				break;
			case 0:
				// value not changed
				break;
			case 2:
				published = false; // the value is published by the next poll
				break;
			default:
				syslog(LOG_ERR, "Device %s control [%s] provided invalid data [%s]. Deactivate erroneous device.", dp->m_id.c_str(), fname.c_str(), data);
				DeactivateDevice(dp, "r", false);
				return;
			}

		}
	}
	if (updated && dp->m_timeStamping) {
		struct timeval tv;
		struct tm lt;
		char tbuf[64];
		gettimeofday(&tv, NULL);
		localtime_r(&tv.tv_sec, &lt); // driver instances poll in their own threads: localtime() result would be shared
		snprintf(tbuf, SNPRLEN(tbuf), "%04d-%02d-%02d %02d:%02d:%02d.%03d %lu",
				lt.tm_year + 1900,
				lt.tm_mon + 1,
				lt.tm_mday,
				lt.tm_hour,
				lt.tm_min,
				lt.tm_sec,
				(int)(tv.tv_usec/1000),
				(unsigned long)tv.tv_sec
				);
		DBGLOG(LOG_DEBUG, "Publish timestamp to [%s]", dp->m_mqttTimeTopic.c_str());
		if (m_mqttCli.Publish(NULL, dp->m_mqttTimeTopic, tbuf, dp->m_devQoS, true) != MOSQ_ERR_SUCCESS) {
			published = false;
		}
	}
	if (published && dp->m_republish) {
		syslog(LOG_DEBUG, "Device [%s] values are republished", dp->m_id.c_str());
		dp->m_republish = false;
	}
	if (!oneTime) {
		EnqueueDevData(dp, readT + milliseconds(dp->m_pollInterval));
	}
}

//
// Every attempt writes the whole value anew. When all of them have failed, one more access check tells
// a disappeared control from a write error. The failures are logged with logLevel: errors by default, but the caller
// may know that they are repetitions of a failure which has been logged already (see VerifyControls())
//
int OWFSDriver::WriteControl(const char *fname, const char *val, int retries, int logLevel) {
	size_t len = strlen(val);
	int rc = 0;

	syslog(LOG_DEBUG, "Writing control [%s] with [%s]", fname, val);
	for (int i = Attempts(retries); i > 0; --i) {
		if ((rc = WriteOnce(fname, val, len, logLevel)) >= 0) {
			DBGLOG(LOG_DEBUG, "Control [%s] data written", fname);
			return 1;
		}
		syslog(logLevel, "Control wr owfs [%s] write error, retries %d, (%d): %s", fname, i, rc, ErrorText(rc));
	}
	if ((rc = AccessOnce(fname, true, logLevel)) != 0) {
		syslog(logLevel, "Control wr owfs [%s] access error (%d): %s", fname, rc, ErrorText(rc));
		return -1;
	}
	return -2;
}

void OWFSDriver::ProcessMessage(struct mosquitto_message *message) {
	const char *fname = NULL;

	syslog(LOG_DEBUG, "Got mqtt data [%.*s] (%d bytes) for [%s]", message->payloadlen, (char*)(message->payload), message->payloadlen, message->topic);
	decltype(m_subscrPool)::iterator p = m_subscrPool.find(message->topic);
	if (p == m_subscrPool.end()) {
		syslog(LOG_ERR, "mqtt message for non-registered topic [%s] - ignored", message->topic);
		return;
	}
	if (p->second->m_dev->m_existance != OWDeviceData::DEV_WORKING) {
		// a published device keeps its subscriptions while it is not working: a command is a reason to check the device
		// right now instead of waiting for the next scan
		OWDeviceData *dev = p->second->m_dev;
		syslog(LOG_INFO, "mqtt message for topic [%s] of non-active device [%s]: trying to activate it", message->topic, dev->m_id.c_str());
		if ((dev->m_existance != OWDeviceData::DEV_ABSENT) || !TryActivate(dev)) {
			syslog(LOG_ERR, "mqtt message for topic [%s] of non-active device [%s] - ignored", message->topic, dev->m_id.c_str());
			return;
		}
	}

	// payload is NUL-terminated by EvtMqtt, which owns the copy
	if (!p->second->m_ccfg.m_controlCvt->SetFromReceive((char*)message->payload)) {
		syslog(LOG_ERR, "Device [%s] got invalid data [%s] for topic [%s]", p->second->m_dev->m_id.c_str(), (const char*)message->payload, message->topic);
		return;
	}
	fname = p->second->m_owfsWriteFName.c_str();
	int rc = -1;
	const char *strVal = p->second->m_ccfg.m_controlCvt->GetToWrite();
	if ((p->second->m_ccfg.m_swc == ControlCvt::SeparateWriteControl::SWC_NONE) || (p->second->m_ccfg.m_swc == ControlCvt::SeparateWriteControl::SWC_LEVEL)) {
		DBGLOG(LOG_DEBUG, "Writing control [%s] directly", fname);
		if ((rc = WriteControl(fname, strVal, p->second->m_dev->m_retries)) > 0) {
			syslog(LOG_INFO, "Control [%s] written with data [%s] from topic [%s]", fname, strVal, message->topic);
		} else {
			if (rc == -1) {
				syslog(LOG_ERR, "Device [%s] control [%s] disappeared. Deactivate lost device.", p->second->m_dev->m_id.c_str(), fname);
				DeactivateDevice(p->second->m_dev, "w", false);
			} else {
				syslog(LOG_ERR, "Device [%s] control [%s] write error. Deactivate lost device.", p->second->m_dev->m_id.c_str(), fname);
				DeactivateDevice(p->second->m_dev, "w", false);
			}
			return;
		}
	} else {
		// separate controling is allowed only for int type controls
		int newVal = atoi(strVal);
		string &rfname = p->second->m_owfsReadFName;
		int lastVal;

		if (NOW - p->second->m_dev->m_lastReportTime > milliseconds(p->second->m_dev->m_pollInterval)) { // we have no valid control state now
			char data[OWFS_VAL_BUF_SIZE];
			int dataLen;
			if (p->second->m_ccfg.m_read) {
				DBGLOG(LOG_DEBUG, "Retrieving fresh control [%s] value", rfname.c_str());
				if ((dataLen = ReadValue(rfname, &data[0], sizeof(data), p->second->m_dev->m_retries)) < 0) {
					if (dataLen == -1) {
						syslog(LOG_ERR, "Device [%s] control [%s] disappeared. Deactivate lost device.", p->second->m_dev->m_id.c_str(), rfname.c_str());
						DeactivateDevice(p->second->m_dev, "r", false);
					} else {
						syslog(LOG_ERR, "Device [%s] control [%s] read failed. Deactivate erroneous device.", p->second->m_dev->m_id.c_str(), rfname.c_str());
						DeactivateDevice(p->second->m_dev, "r", false);
					}
					return;
				}
				if ((dataLen == 0) && CreatesControls()) {
					// no value yet: the state is unknown, so the command is executed the way it is for non-read controls
					DBGLOG(LOG_DEBUG, "Negating control [%s] value: no value yet", rfname.c_str());
					lastVal = newVal?0:1;
				} else if (!p->second->m_ccfg.m_controlCvt->SetFromRead(data)) {
					syslog(LOG_ERR, "Device [%s] control [%s] returned invalid data [%s]. Ignored", p->second->m_dev->m_id.c_str(), rfname.c_str(), data);
					return;
				} else {
					lastVal = atoi(p->second->m_ccfg.m_controlCvt->GetToPublish());
				}
			} else {
				// for non-read controls just make flip-flop
				DBGLOG(LOG_DEBUG, "Negating control [%s] value", rfname.c_str());
				lastVal = newVal?0:1;
			}
		} else {
			DBGLOG(LOG_DEBUG, "Use last control [%s] value", rfname.c_str());
			lastVal = atoi(p->second->m_lastVal.c_str());
		}
		if (!lastVal != !newVal) { // make boolean comparision
			const char *firstVal, *secondVal;
			if (p->second->m_ccfg.m_swc == ControlCvt::SeparateWriteControl::SWC_EDGE) {
				DBGLOG(LOG_DEBUG, "Edging control [%s]", fname);
				firstVal = "0";
				secondVal = "1";
			} else {
				DBGLOG(LOG_DEBUG, "Falling control [%s]", fname);
				firstVal = "1";
				secondVal = "0";
			}
			if ((rc = WriteControl(fname, firstVal, p->second->m_dev->m_retries)) > 0) {
				syslog(LOG_INFO, "Control [%s] written with first data [%s] by topic [%s]", fname, strVal, message->topic);
			} else {
				if (rc == -1) {
					syslog(LOG_ERR, "Device [%s] control [%s] disappeared. Deactivate lost device.", p->second->m_dev->m_id.c_str(), fname);
					DeactivateDevice(p->second->m_dev, "w", false);
				} else {
					syslog(LOG_ERR, "Device [%s] control [%s] write error. Deactivate lost device.", p->second->m_dev->m_id.c_str(), fname);
					DeactivateDevice(p->second->m_dev, "w", false);
				}
				return;
			}
			if ((rc = WriteControl(fname, secondVal, p->second->m_dev->m_retries)) > 0) {
				syslog(LOG_INFO, "Control [%s] written with second data [%s] by topic [%s]", fname, strVal, message->topic);
			} else {
				if (rc == -1) {
					syslog(LOG_ERR, "Device [%s] control [%s] disappeared. Deactivate lost device.", p->second->m_dev->m_id.c_str(), fname);
					DeactivateDevice(p->second->m_dev, "w", false);
				} else {
					syslog(LOG_ERR, "Device [%s] control [%s] write error. Deactivate lost device.", p->second->m_dev->m_id.c_str(), fname);
					DeactivateDevice(p->second->m_dev, "w", false);
				}
				return;
			}
		} else {
			syslog(LOG_DEBUG, "Command to %s control [%s] ignored. Existing state [%d]", newVal?"enable":"disable", fname, lastVal);
		}
	}
	EnqueueDevData(p->second->m_dev, milliseconds(p->second->m_ccfg.m_updateDelay), true); // one-time rescan of possible changed value
}

void OWFSDriver::ProcessDirEntry(const char *entry) {
  const char *p;
  int rc = -1;
  DevAddResult ar;
  OWDeviceData *dd;

    DBGLOG(LOG_DEBUG, "Got dir entry [%s]", entry);
    p = strrchr(entry, '/'); // entry may be provided as a full path so we need to extract only 'filename' part
    if (p != NULL) {
    	entry = p + 1;
    }
    rc = fnmatch(m_drvCfg.GetScanMask().c_str(), entry, 0);
    if (rc == FNM_NOMATCH) {
        return;
    } else if (rc != 0) {
    	syslog(LOG_ERR, "fnmatch can not match [%s] against [%s]", entry, m_drvCfg.GetScanMask().c_str());
    	return;
    }
    DBGLOG(LOG_DEBUG, "Matched device [%s]", entry);
    m_scanFound.insert(entry);
    dd = FindDevice(entry);
    if (dd == NULL) {
    	ar = AddDevice(entry, &dd);
    	if (dd == NULL) {
    		syslog(LOG_ERR, "Unable to configure device [%s] - not activated", entry);
    		return;
    	}
    	if (ar == DEV_CFG_ERR) {
   			dd->m_existance = OWDeviceData::DEV_CFG_ERROR;
    		syslog(LOG_ERR, "Unable to configure device [%s] - hold", entry);
    		return;
    	}
    	if (ar == DEV_DISABLED) {
    		syslog(LOG_INFO, "Device [%s] is disabled by the configuration - ignored", entry);
    		return;
    	}
    	dd->m_existance = OWDeviceData::DEV_NEW;
    }
    if ((dd->m_existance == OWDeviceData::DEV_CFG_ERROR) || (dd->m_existance == OWDeviceData::DEV_DISABLED)) {
    	return;
    }
   	dd->m_rescanCount = m_scanCount;
   	if ((dd->m_existance == OWDeviceData::DEV_ABSENT) || (dd->m_existance == OWDeviceData::DEV_NEW)) {
   		TryActivate(dd);
    }
}

bool OWFSDriver::TryActivate(OWDeviceData *dd) {
	const char *kind = (dd->m_existance == OWDeviceData::DEV_NEW) ? "new" : "reappeared";
	bool ok = (VerifyControls(dd, true) >= 0);
	if (!ok) {
		syslog(dd->m_verifyFailed ? LOG_DEBUG : LOG_ERR, "Unable to verify %s device [%s] - mark absent", kind, dd->m_id.c_str());
	} else if (ActivateDevice(dd) < 0) {
		syslog(LOG_ERR, "Unable to refresh %s device [%s] - mark absent", kind, dd->m_id.c_str());
		ok = false;
	}
	dd->m_verifyFailed = !ok;
	if (ok) {
		dd->m_existance = OWDeviceData::DEV_WORKING;
		dd->m_rescanCount = m_scanCount; // it is not lost for the scans even when a command has activated it
		return true;
	}
	dd->m_existance = OWDeviceData::DEV_ABSENT;
	if (dd->m_persist && !dd->m_inMQTT) {
		syslog(LOG_NOTICE, "Publishing persistent device [%s] as not working", dd->m_id.c_str());
		PublishInactive(dd);
	}
	return false;
}

void OWFSDriver::ProcessNamedDevice(const string &id) {
	if (CreatesControls()) {
		ProcessDirEntry(id.c_str()); // write access to its controls creates their files along with its directory
		return;
	}
	if (fnmatch(m_drvCfg.GetScanMask().c_str(), id.c_str(), 0) != 0) {
		return; // the scan can never find it
	}
	OWDeviceData *dd = FindDevice(id);
	if (dd == NULL) {
		DevAddResult ar = AddDevice(id, &dd);
		if (dd == NULL) {
			syslog(LOG_ERR, "Unable to configure device [%s] - not activated", id.c_str());
			return;
		}
		if (ar == DEV_CFG_ERR) {
			dd->m_existance = OWDeviceData::DEV_CFG_ERROR;
			syslog(LOG_ERR, "Unable to configure device [%s] - hold", id.c_str());
			return;
		}
		if (ar == DEV_DISABLED) {
			syslog(LOG_INFO, "Device [%s] is disabled by the configuration - ignored", id.c_str());
			return;
		}
		dd->m_existance = OWDeviceData::DEV_NEW;
	}
	if ((dd->m_existance == OWDeviceData::DEV_CFG_ERROR) || (dd->m_existance == OWDeviceData::DEV_DISABLED)) {
		return;
	}
	// the scan has not found the device, so there is nothing to verify: it is not available
	if ((dd->m_existance != OWDeviceData::DEV_WORKING) && dd->m_persist && !dd->m_inMQTT) {
		syslog(LOG_NOTICE, "Publishing persistent device [%s] as not working: it is not found", dd->m_id.c_str());
		dd->m_existance = OWDeviceData::DEV_ABSENT;
		PublishInactive(dd);
	}
}

//
// Devices found by the scan are processed by ProcessDirEntry(); lost devices are checked only after a successful scan
//
int OWFSDriver::Rescan() {
	DBGLOG(LOG_DEBUG, "Starting devices rescan by {%lld}", NOWMSEC);
    TPoint t = NOW;

    ++m_scanCount;
    m_scanFound.clear();
    if (ScanBasePath() >= 0) {
        DBGLOG0(LOG_DEBUG, "Dir scanning completed");
        // devices given by name are known to the driver even when the scan has not found them
        for (auto &id : m_drvCfg.GetExplicitDevices()) {
        	if (m_scanFound.find(id) == m_scanFound.end()) {
        		ProcessNamedDevice(id);
        	}
        }
    	for (auto &p : m_devPool) {
    		if (p.second->m_existance == OWDeviceData::DEV_WORKING) {
    			if (m_scanCount > p.second->m_rescanCount + p.second->m_graceCycles) {
    				syslog(LOG_ERR, "Deactivate lost device [%s]", p.second->m_id.c_str());
    				DeactivateDevice(p.second.get(), "r", false);
    			}
    		}
    	}
        DBGLOG0(LOG_DEBUG, "Lost devices check completed");
    }
    ScheduleRescan(t);

	return 1;
}

void OWFSDriver::Subscribe(const string &topic, const char *cname, OWControlData *cp) {
	DBGLOG(LOG_DEBUG, "Subscribing to [%s], control[%s]", topic.c_str(), cname);
	m_subscrPool[topic] = cp;
	int rc = m_mqttCli.Subscribe(NULL, topic, cp->m_ccfg.m_mqttQoS);
	if (rc != MOSQ_ERR_SUCCESS) {
		syslog(LOG_DEBUG, "Subscribing to [%s] failed (%d), to be repeated after mqtt reconnection", topic.c_str(), rc);
	}
}

void OWFSDriver::Unsubscribe(const string &topic) {
	DBGLOG(LOG_DEBUG, "Unsubscribing to [%s]", topic.c_str());
	decltype(m_subscrPool)::iterator p = m_subscrPool.find(topic);
	if (p == m_subscrPool.end()) {
		syslog(LOG_DEBUG, "Unsubscribing of non-subscribed topic [%s]", topic.c_str()); // could happen for non-active devices
	} else {
		m_subscrPool.erase(p);
	}
	m_mqttCli.Unsubscribe(NULL, topic);
}


//
// Restore the mqtt state of the devices after reconnection to the broker. With a clean session the broker has dropped
// the subscriptions; its retained topics may be lost too (restart without persistence) or miss the publications which
// have failed without connection:
//  - working devices: meta topics are published, subscriptions are renewed, error topics are cleared, and a one-time poll
//    publishes all the values (and the time stamp) regardless of changes_only;
//  - published devices which are not working: meta topics and the errors of the controls are published, subscriptions
//    are renewed (a command makes the driver try to activate the device), their values are published by the first poll
//    after reactivation.
// The last values (OWControlData::m_lastVal) are kept: edge and fall controls depend on them.
//
void OWFSDriver::RestoreMQTT() {
	syslog(LOG_INFO, "Restoring mqtt topics and subscriptions of devices for %s", m_drvCfg.GetBasePath().c_str());
	for (auto &p : m_devPool) {
		OWDeviceData *dev = p.second.get();
		if (!dev->m_inMQTT) {
			continue;
		}
		bool working = (dev->m_existance == OWDeviceData::DEV_WORKING);
		syslog(LOG_DEBUG, "Restoring mqtt topics of %s device [%s]", working ? "working" : "deactivated", dev->m_id.c_str());
		for (auto &mp: dev->m_mqttParams) {
			DBGLOG(LOG_DEBUG, " publish [%s] <= [%s]", mp.first.c_str(), mp.second.c_str());
			m_mqttCli.Publish(NULL, mp.first, mp.second, dev->m_devQoS, true);
		}
		bool genPoll = false;
		for (auto &cp : dev->m_controls) {
			if (!cp.second.m_mqttListenTopic.empty()) { // a device which is not working keeps its subscriptions too
				Subscribe(cp.second.m_mqttListenTopic, cp.first.c_str(), &(cp.second));
			}
			if (!cp.second.m_mqttErrorTopic.empty()) {
				string err = working ? "" : AccessError(cp.second.m_ccfg);
				DBGLOG(LOG_DEBUG, " publish error [%s] <= [%s]", cp.second.m_mqttErrorTopic.c_str(), err.c_str());
				m_mqttCli.Publish(NULL, cp.second.m_mqttErrorTopic, err, cp.second.m_ccfg.m_mqttQoS, true);
			}
			if (!cp.second.m_owfsReadFName.empty()) {
				genPoll = true;
			}
		}
		dev->m_republish = true;
		if (working && genPoll) {
			EnqueueDevData(dev, milliseconds(0), true);
		}
	}
}

//
// Connection callbacks are called by the mqtt client thread, so the restoration is done by the driver thread.
// The first connection needs no restoration: devices publish everything upon activation
//
void OWFSDriver::OnConnect(int rc) {
	if ((rc == 0) && m_mqttLost.exchange(false)) {
		EnqueueCtl(EEvtCtl::ECTL_MQTT_RECONNECTED);
	}
}

void OWFSDriver::OnDisconnect(int rc) {
	m_mqttLost = true;
}

void OWFSDriver::OnSubscribe(int mid, int qos_count, const int *granted_qos) {
	// no immediate action upon subscription activation
}

void OWFSDriver::OnMessage(const struct mosquitto_message *message) {
	DBGLOG(LOG_DEBUG, "Got mqtt message for [%s] containing [%.*s], qos=%d, retain=%d, mid=%d",
			message->topic?message->topic:"NULL", message->payloadlen, message->payload?(const char*)message->payload:"NULL", message->qos, message->retain, message->mid);
	if ((message->topic != NULL) && (message->payload != NULL) && (message->payloadlen > 0)) {
		EnqueueMQTTData(message);
	} else {
		syslog(LOG_ERR, "Got incomplete mqtt message for topic [%s] containing [%.*s], qos=%d, retain=%d, mid=%d",
			message->topic?message->topic:"NULL", message->payloadlen, message->payload?(const char*)message->payload:"NULL", message->qos, message->retain, message->mid);
	}
}

