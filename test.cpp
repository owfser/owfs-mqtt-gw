//
// owfs<->mqtt gateway/mapper/translator
// simple (regression) test
// !!! beware that this test approach is not crossplatform since it depends on readdir() and map<>::iterator implementations (order of execution)
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#include <iostream>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <sstream>
#include <string>
#include <map>
#include <set>
#include <functional>
#include <thread>
#include <chrono>
#include <cstdarg>
#include <cerrno>

using namespace std;

#include <dirent.h>
#include <stdio.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <getopt.h>
#include <syslog.h>
// for dirname()
#include <libgen.h>


#include <mosquittopp.h>
#include <ownetapi.h>

#include "mqtt_iface.h"

#include "common_defs.h"
#include "file_logger.h"
#include "dev_config.h"
#include "owfs_drv_cfg.h"
#include "owfs_drv.h"
#include "owfs_drv_fs.h"
#include "owfs_drv_ownet.h"

USED static char s_RCSVersion[] = "$Id: test.cpp 576 2026-11-21 19:05:23Z maxwolf $";



// recursive mkdir from https://stackoverflow.com/questions/2336242/recursive-mkdir-system-call-on-unix
int mkpath(const char *dir, mode_t mode)
{
    struct stat sb;
    if (!dir) {
        errno = EINVAL;
        return 1;
    }
    if (!stat(dir, &sb))
        return 0;
    mkpath(dirname(strdupa(dir)), mode);
    return mkdir(dir, mode);
}


void cleanup() {
	syslog(LOG_WARNING, "Test run completed");
	closelog();
}


//
// failed checks of the test: the test exits with code 1 if there are any
//
static int TestFailures = 0;

#ifdef __GNUC__
static void TestFail(const char *fmt, ...) __attribute__ ((format (printf, 1, 2)));
#endif
static void TestFail(const char *fmt, ...) {
	char buf[1024];
	va_list p;
	va_start(p, fmt);
	vsnprintf(buf, sizeof(buf), fmt, p);
	va_end(p);
	++TestFailures;
	syslog(LOG_ERR, "TEST FAILED: %s", buf);
}

//
// "key:count" list of counters
//
static string CountersStr(const map<string, int> &counters) {
	string s;
	for (auto &p : counters) {
		if (!s.empty()) {
			s += ' ';
		}
		s.append(p.first).append(":").append(to_string(p.second));
	}
	return s;
}



//
// dummy mqtt emulator for the test
//
class MQTTEmulator : public MQTTConnector {
public:
	MQTTEmulator(const string &host, int port, int keepalive) : MQTTConnector(host, port, keepalive) {
		syslog(LOG_INFO, "MQTT: created");
	}

	virtual ~MQTTEmulator() {
		syslog(LOG_INFO, "MQTT: destroyed");

	}

    virtual int Connect(MQTTCallbackInterface *handler) {
    	MQTTConnector::Connect(handler);
    	syslog(LOG_INFO, "MQTT: Connect initiated");
    	m_connected = true;
    	m_handler->OnConnect(0);
    	return 1;
    }

    virtual void Disconnect() {
    	syslog(LOG_INFO, "MQTT: Disconnect initiated");
    	m_connected = false;
    	m_handler->OnDisconnect(0);
    }

    // publications, subscriptions and unsubscriptions fail without connection the way MQTTClient ones do
    virtual int Publish(int *mid, const std::string& topic, const std::string& payload="", int qos=0, bool retain=false) {
    	if (!m_connected) {
    		syslog(LOG_INFO, "MQTT: no connection to publish to [%s] data [{%s}]", topic.c_str(), payload.c_str());
    		return MOSQ_ERR_NO_CONN;
    	}
    	syslog(LOG_INFO, "MQTT: publish to [%s] data [{%s}], qos=%d, retain=%d", topic.c_str(), payload.c_str(), qos, retain);
    	m_lastPayload[topic] = payload;
    	m_lastQoS[topic] = qos;
    	m_lastRetain[topic] = retain;
    	m_handler->OnPublish(0);
    	return MOSQ_ERR_SUCCESS;
    }

    map<string, string> m_lastPayload; // the last published payload per topic (retained or not): topics of the broker
    map<string, int> m_lastQoS;        // QoS of the last publication per topic
    map<string, bool> m_lastRetain;    // retain flag of the last publication per topic
    set<string> m_subscribed;          // subscriptions of the client kept by the broker
    map<string, int> m_subscrQoS;      // QoS of the last subscription per topic

    virtual int Subscribe(int *mid, const std::string& sub, int qos = 0) {
    	if (!m_connected) {
    		syslog(LOG_INFO, "MQTT: no connection for subscription [%s]", sub.c_str());
    		return MOSQ_ERR_NO_CONN;
    	}
    	syslog(LOG_INFO, "MQTT: subscription [%s], qos=%d", sub.c_str(), qos);
    	m_subscribed.insert(sub);
    	m_subscrQoS[sub] = qos;
    	m_handler->OnSubscribe(0, 0, NULL);
    	return MOSQ_ERR_SUCCESS;
    }

    virtual int Unsubscribe(int *mid, const string& sub) {
    	if (!m_connected) {
    		syslog(LOG_INFO, "MQTT: no connection for unsubscription [%s]", sub.c_str());
    		return MOSQ_ERR_NO_CONN;
    	}
    	syslog(LOG_INFO, "MQTT: unsubscription [%s]", sub.c_str());
    	m_subscribed.erase(sub);
    	m_handler->OnUnsubscribe(0);
    	return MOSQ_ERR_SUCCESS;
    }

    // connection loss: with a clean session the broker drops the subscriptions; when it is restarted without
    // persistence, the retained topics are lost too
    void Drop(bool retainedLost) {
    	syslog(LOG_INFO, "MQTT: connection lost%s", retainedLost ? " with retained topics" : "");
    	m_connected = false;
    	m_subscribed.clear();
    	if (retainedLost) {
    		m_lastPayload.clear();
    	}
    	m_handler->OnDisconnect(MOSQ_ERR_CONN_LOST);
    }

    // connection restored by the client
    void Restore() {
    	syslog(LOG_INFO, "MQTT: connection restored");
    	m_connected = true;
    	m_handler->OnConnect(0);
    }

private:
    bool m_connected = false;
public:


    // deliver a message to the handler the way the mqtt client does; the payload does not have to be NUL-terminated
    void FeedMessage(const std::string& topic, const char *payload, int payloadlen, int qos = 0, bool retain = false) {
    	struct mosquitto_message message;
    	static int mid = 0;
    	memset(&message, 0, sizeof(message)); // OnMessage logs all the fields
    	message.mid = ++mid;
    	message.payload = (void*)payload;
    	message.payloadlen = payloadlen;
    	message.topic = (char*)topic.c_str();
    	message.qos = qos;
    	message.retain = retain;
    	syslog(LOG_INFO, "MQTT: feeding [%s] with %d bytes", topic.c_str(), payloadlen);
    	m_handler->OnMessage(&message);
    }
};


//
// make owfs-like file structure reflecting the configured device
//
void CreateDeviceControls(OWDeviceData *dev, int& cnt) {
	char buf[16];
  ssize_t l, lw;
	for (auto &cp : dev->m_controls) {
		if (cp.second.m_ccfg.m_read) {
			syslog(LOG_INFO, "Creating control read file [%s]", cp.second.m_owfsReadFName.c_str());
			string dirName = cp.second.m_owfsReadFName;
			dirName = dirName.substr(0, dirName.find_last_of('/'));
			if ((mkpath(dirName.c_str(), S_IFDIR|S_IRWXU) < 0) && (errno != EEXIST)) {
				syslog(LOG_ERR, "Unable to create directory [%s](%d):%s", dirName.c_str(), errno, strerror(errno));
			} else {
				int fd = open(cp.second.m_owfsReadFName.c_str(), O_CREAT | O_WRONLY | O_TRUNC, S_IRWXU);
				if (fd < 0) {
					syslog(LOG_ERR, "Unable to create file [%s]", cp.second.m_owfsReadFName.c_str());
				} else {
					sprintf(buf, "%d", cnt++);
					l = strlen(buf);
					lw = write(fd, buf, l);
					close(fd);
					if (lw < 0) {
						syslog(LOG_ERR, "Control [%s] writting error (%d):%s", cp.second.m_owfsReadFName.c_str(), errno, strerror(errno));
					} else if (l != lw) {
						syslog(LOG_ERR, "Control [%s] written with %zd bytes instead of %zd", cp.second.m_owfsReadFName.c_str(), lw, l);
				}
			}
		}
		}
		if (cp.second.m_ccfg.m_write) {
			string fname = cp.second.m_owfsWriteFName;
			syslog(LOG_INFO, "Creating control write file [%s]", fname.c_str());
			string dirName = fname;
			dirName = dirName.substr(0, dirName.find_last_of('/'));
			if ((mkpath(dirName.c_str(), S_IFDIR|S_IRWXU) < 0) && (errno != EEXIST)) {
				syslog(LOG_ERR, "Unable to create directory [%s](%d):%s", dirName.c_str(), errno, strerror(errno));
			} else {
				int fd = open(fname.c_str(), O_CREAT | O_WRONLY, S_IRWXU);
				if (fd < 0) {
					syslog(LOG_ERR, "Unable to create file [%s]", fname.c_str());
				} else {
					close(fd);
				}
			}
		}
	}
}


//
// update owfs-like file structure with new values for the given device
//
void UpdateDeviceControls(OWDeviceData *dev, int& cnt) {
  char buf[16];
  ssize_t l, lw;
	for (auto &cp : dev->m_controls) {
		if (cp.second.m_ccfg.m_read) {
   			sprintf(buf, "%d", cnt++);
   			l = strlen(buf);
			syslog(LOG_INFO, "Updating control read file [%s] with [%s]", cp.second.m_owfsReadFName.c_str(), buf);
   			int fd = open(cp.second.m_owfsReadFName.c_str(), O_CREAT | O_WRONLY | O_TRUNC, S_IRWXU);
   			if (fd < 0) {
   				syslog(LOG_ERR, "Unable to create file [%s]", cp.second.m_owfsReadFName.c_str());
   			} else {
   				lw = write(fd, buf, l);
   				close(fd);
   				if (lw < 0) {
   					syslog(LOG_ERR, "Control [%s] writting error (%d):%s", cp.second.m_owfsReadFName.c_str(), errno, strerror(errno));
   				} else if (l != lw) {
   					syslog(LOG_ERR, "Control [%s] written with %zd bytes instead of %zd", cp.second.m_owfsReadFName.c_str(), lw, l);
   				}
   			}
		}
	}
}


//
// update particular file corresponding to specified device control
//
void UpdateDeviceControl(OWDeviceData *dev, const char *ctrlName, const char *val) {
  ssize_t l, lw;
	for (auto &cp : dev->m_controls) {
		if (strcmp(ctrlName, cp.second.m_owfsReadFName.c_str()) == 0) {
			syslog(LOG_INFO, "Updating exact control read file [%s] with [%s]", cp.second.m_owfsReadFName.c_str(), val);
			int fd = open(cp.second.m_owfsReadFName.c_str(), O_CREAT | O_WRONLY | O_TRUNC, S_IRWXU);
			if (fd < 0) {
				syslog(LOG_ERR, "Unable to create file [%s]", cp.second.m_owfsReadFName.c_str());
			} else {
   				l = strlen(val);
   				lw = write(fd, val, l);
   				close(fd);
   				if (lw < 0) {
   					syslog(LOG_ERR, "Control [%s] writting error (%d):%s", cp.second.m_owfsReadFName.c_str(), errno, strerror(errno));
   				} else if (l != lw) {
   					syslog(LOG_ERR, "Control [%s] written with %zd bytes instead of %zd", cp.second.m_owfsReadFName.c_str(), lw, l);
   				}
			}
			return;
		}
	}
}


//
// remove a file of the owfs-like structure (errno is logged only on failure: otherwise it is a leftover)
//
void RemoveTestFile(const string &fname) {
	if (unlink(fname.c_str()) == 0) {
		syslog(LOG_INFO, "Removed file [%s]", fname.c_str());
	} else {
		syslog(LOG_WARNING, "File [%s] not removed (%d): %s", fname.c_str(), errno, strerror(errno));
	}
}

//
// remove a directory of the owfs-like structure
//
void RemoveTestDir(const string &dirName) {
	if (rmdir(dirName.c_str()) == 0) {
		syslog(LOG_INFO, "Removed dir [%s]", dirName.c_str());
	} else {
		syslog(LOG_WARNING, "Dir [%s] not removed (%d): %s", dirName.c_str(), errno, strerror(errno));
	}
}

//
// create (or overwrite) a file of the owfs-like structure with the given content
//
void WriteTestFile(const string &fname, const char *val) {
	string dirName = fname.substr(0, fname.find_last_of('/'));
	if ((mkpath(dirName.c_str(), S_IFDIR|S_IRWXU) < 0) && (errno != EEXIST)) {
		syslog(LOG_ERR, "Unable to create directory [%s](%d):%s", dirName.c_str(), errno, strerror(errno));
		return;
	}
	syslog(LOG_INFO, "Writing file [%s] with [%s]", fname.c_str(), val);
	int fd = open(fname.c_str(), O_CREAT | O_WRONLY | O_TRUNC, S_IRWXU);
	if (fd < 0) {
		syslog(LOG_ERR, "Unable to create file [%s] (%d): %s", fname.c_str(), errno, strerror(errno));
		return;
	}
	ssize_t l = strlen(val);
	ssize_t lw = write(fd, val, l);
	close(fd);
	if (lw != l) {
		syslog(LOG_ERR, "File [%s] written with %zd bytes instead of %zd", fname.c_str(), lw, l);
	}
}

//
// read the whole content of a small file ("<error>" if it can not be read)
//
string ReadTestFile(const string &fname) {
	char buf[64];
	int fd = open(fname.c_str(), O_RDONLY);
	if (fd < 0) {
		return "<error>";
	}
	ssize_t l = read(fd, buf, sizeof(buf) - 1);
	close(fd);
	if (l < 0) {
		return "<error>";
	}
	return string(buf, l);
}

//
// text of the given length without spaces: "abc...zab..."
//
static string PatternText(size_t len) {
	string s;
	for (size_t i = 0; i < len; ++i) {
		s += (char)('a' + i % 26);
	}
	return s;
}

//
// remove previously created owfs-like file structure (controls)
//
void RemoveDeviceControls(OWDeviceData *dev) {
	syslog(LOG_INFO, "Removing controls/files for device [%s]", dev->m_id.c_str());
	for (auto &cp : dev->m_controls) {
		if (cp.second.m_ccfg.m_read) {
			RemoveTestFile(cp.second.m_owfsReadFName);
		}
		// a control is read and written through the same file unless a separate write control is configured
		if (cp.second.m_ccfg.m_write && (cp.second.m_owfsWriteFName != cp.second.m_owfsReadFName)) {
			RemoveTestFile(cp.second.m_owfsWriteFName);
		}
	}
}

//
// remove previously created owfs-like dir structure
//
void RemoveDeviceDir(OWDeviceData *dev) {
	string dirName;
	syslog(LOG_INFO, "Removing device [%s] control dir", dev->m_id.c_str());
	for (auto &cp : dev->m_controls) {
		if (cp.second.m_ccfg.m_read) {
			dirName = cp.second.m_owfsReadFName;
			break;
		} else if (cp.second.m_ccfg.m_write) {
			dirName = cp.second.m_owfsWriteFName;
			break;
		}
	}
	dirName = dirName.substr(0, dirName.find_last_of('/'));
	RemoveTestDir(dirName);
}


//
// Devices of the scenario (see test.json)
//
static const char *DevId0 = "99.000000000000"; // template device: mqtt writes, control file changes
static const char *DevId1 = "99.000000000001"; // template device: loses a control file (step 3), then the whole dir (step 4)
static const char *DevId2 = "99.000000000002"; // overriding device with invalid data: reactivated by every rescan, deactivated by every poll
static const char *DevIdS = "98.0000000000a1"; // write error (step 1), reactivation with init_val and stale poll of the 1st activation (step 3)
static const char *DevIdL = "98.0000000000b1"; // found by rescan (step 1), activated (step 2), lost after 2 missed rescans (step 5)
static const char *DevIdDup = "99.00000000000a"; // two controls with the same mqtt_name (one of them from the template): config error

#define TEST_STEPS 5

//
// Device states right after rescan N (ExpStates[N - 1]) as id:state/activation number/last rescan that has found the device,
// state: A - absent, N - new, W - working, C - config error, E - error, D - disabled.
// The devices given by name in test.json which have no directories are known to the driver since the 1st rescan, though
// no rescan finds them: 97.* (absent, the last one is disabled) and 99.* with configuration errors
//
#define NAMED_97 "97.0000000000c1:A/0/0 97.0000000000c2:A/0/0 97.0000000000d1:D/0/0 "
#define NAMED_99 " 99.000000000003:C/0/0 99.000000000004:C/0/0 99.000000000005:C/0/0 99.000000000006:C/0/0 99.000000000007:C/0/0" \
	" 99.000000000008:C/0/0 99.000000000009:C/0/0 99.00000000000a:C/0/0"
static const char *ExpStates[TEST_STEPS] = {
	NAMED_97 "98.0000000000a1:W/1/1 98.0000000000b1:A/0/1 99.000000000000:W/1/1 99.000000000001:W/1/1 99.000000000002:W/2/1" NAMED_99,
	NAMED_97 "98.0000000000a1:A/1/2 98.0000000000b1:W/1/2 99.000000000000:W/1/2 99.000000000001:W/1/2 99.000000000002:W/3/2" NAMED_99,
	NAMED_97 "98.0000000000a1:W/2/3 98.0000000000b1:W/1/3 99.000000000000:W/1/3 99.000000000001:W/1/3 99.000000000002:W/4/3" NAMED_99,
	NAMED_97 "98.0000000000a1:W/2/4 98.0000000000b1:W/1/3 99.000000000000:W/1/4 99.000000000001:A/1/4 99.000000000002:W/5/4" NAMED_99,
	NAMED_97 "98.0000000000a1:W/2/5 98.0000000000b1:A/1/3 99.000000000000:W/1/5 99.000000000001:A/1/4 99.000000000002:W/6/5" NAMED_99
};

//
// ReadControl() calls per device and WriteControl() calls (file=value) in window N: from rescan N up to the next one
// (window 0 starts with the driver, window TEST_STEPS ends with the stop).
// A poll of 99.000000000002 reads 2 controls: it stops at the first one with invalid data.
// init_val is written by VerifyControls() through WriteControl(): window 0 has the init writes of the verification
// before the start, 99.000000000002 is reactivated by every rescan, so its init writes are in every window but the last one.
// init_val of read-only controls (float-control of 99.00000000000.) and of separate switched ones (separate-control)
// is never written.
//
#define DEV2_INIT "99.000000000002/float-control=1.1 99.000000000002/int-control=567 99.000000000002/int-control3=222"
static const char *ExpReads[TEST_STEPS + 1] = {
	"98.0000000000a1:1 99.000000000000:5 99.000000000001:5", // polls after activation, 99.000000000002 is skipped as new
	"99.000000000000:15 99.000000000001:5 99.000000000002:2", // 99.000000000000: 2 one-time polls after mqtt writes and the periodic one
	"98.0000000000b1:1 99.000000000000:5 99.000000000001:5 99.000000000002:2",
	"98.0000000000a1:1 99.000000000000:5 99.000000000001:1 99.000000000002:2", // the stale event of 98.0000000000a1 does not poll it
	"99.000000000000:5 99.000000000002:2",
	"99.000000000000:5 99.000000000002:2"
};
static const char *ExpWrites[TEST_STEPS + 1] = {
	"99.000000000000/int-control=456 99.000000000001/int-control=456 98.0000000000a1/rw=7 " DEV2_INIT " " DEV2_INIT,
	"99.000000000000/int-control=2874 99.000000000000/sepctrl=0 99.000000000000/sepctrl=1 98.0000000000a1/rw=5 " DEV2_INIT,
	"98.0000000000a1/rw=7 " DEV2_INIT, // reactivation of 98.0000000000a1 writes its init_val
	DEV2_INIT,
	DEV2_INIT,
	""
};


//
// Driver running the test scenario.
// The actions of step N are executed by the driver thread itself right after rescan N, so they never race with polling and
// mqtt processing, and they do not delay the next rescan (it is scheduled from the start of the current one).
// The test thread only prepares the devices, starts Mainloop() and waits for it.
// Events of a step, msec after its rescan (rescan_interval 1000, see test.json):
//   +0..~80  rescan, checks and actions of the step, processing of mqtt messages fed by the actions
//   +100     polls of the devices activated by the rescan
//   +250     one-time polls after mqtt writes (update_delay 250, step 1)
//   +500     periodic polls of 99.000000000000 and 99.000000000001 (poll_interval == rescan_interval)
//   +750     stale poll event of the 1st activation of 98.0000000000a1 (poll_interval 3250, step 3)
//   +800     stop (step 5)
//
class TestDriverFS : public OWFSDriverFS {
public:
	TestDriverFS(DrvConfig &c, MQTTEmulator &mqtt) : OWFSDriverFS(c, mqtt), m_cnt(0), m_mqtt(mqtt), m_step(0) {}
	virtual ~TestDriverFS() {}

	virtual int Rescan();
	virtual int ReadControl(const char *fname, char *buf, size_t bufLen, int retries = 1);
	virtual int WriteControl(const char *fname, const char *val, int retries = 1, int logLevel = LOG_ERR);

	void CheckWindow(int w); // compare reads/writes since the previous rescan with the expected ones
	int GetStep() const {
		return m_step;
	}
	string DevFile(const char *devId, const char *name = NULL); // owfs-like path of a device dir or control file

	int m_cnt; // next value for control files

private:
	string RelName(const char *fname); // path relative to the base path
	void Step1();
	void Step2();
	void Step3();
	void Step4();
	void Step5();

	MQTTEmulator &m_mqtt;
	int m_step;
	TPoint m_lastScanT;
	map<string, int> m_reads; // ReadControl() calls per device since the last rescan
	string m_writes;          // WriteControl() calls since the last rescan
};

// checks of the mqtt state of a device (defined below)
static void CheckInactivePublished(const string &what, const MQTTEmulator &mqtt, OWDeviceData *d);
static void CheckDeviceUnpublished(const string &what, const MQTTEmulator &mqtt, const string &devId);
static void CheckDeviceRemoved(const string &what, const MQTTEmulator &mqtt, const string &devId, const char *expLeft);

string TestDriverFS::DevFile(const char *devId, const char *name) {
	string fname = m_drvCfg.GetBasePath() + "/" + devId;
	if (name != NULL) {
		fname.append("/").append(name);
	}
	return fname;
}

string TestDriverFS::RelName(const char *fname) {
	string s(fname), base = m_drvCfg.GetBasePath() + "/";
	if (s.compare(0, base.length(), base) == 0) {
		s.erase(0, base.length());
	}
	return s;
}

int TestDriverFS::ReadControl(const char *fname, char *buf, size_t bufLen, int retries) {
	string rel = RelName(fname);
	++m_reads[rel.substr(0, rel.find('/'))];
	return OWFSDriverFS::ReadControl(fname, buf, bufLen, retries);
}

int TestDriverFS::WriteControl(const char *fname, const char *val, int retries, int logLevel) {
	if (!m_writes.empty()) {
		m_writes += ' ';
	}
	m_writes.append(RelName(fname)).append("=").append(val);
	return OWFSDriverFS::WriteControl(fname, val, retries, logLevel);
}

void TestDriverFS::CheckWindow(int w) {
	string reads = CountersStr(m_reads);
	syslog(LOG_INFO, "TEST: window %d reads [%s]", w, reads.c_str());
	if (reads != ExpReads[w]) {
		TestFail("window %d reads [%s] instead of [%s]", w, reads.c_str(), ExpReads[w]);
	}
	syslog(LOG_INFO, "TEST: window %d writes [%s]", w, m_writes.c_str());
	if (m_writes != ExpWrites[w]) {
		TestFail("window %d writes [%s] instead of [%s]", w, m_writes.c_str(), ExpWrites[w]);
	}
	m_reads.clear();
	m_writes.clear();
}

int TestDriverFS::Rescan() {
	TPoint scanT = NOW;
	if (m_step > 0) {
		// the actual interval differs from run to run, so it is logged only when it is wrong
		long long dt = (long long)duration_cast<milliseconds>(scanT - m_lastScanT).count();
		if ((dt < m_drvCfg.GetRescanInterval() - 10) || (dt > m_drvCfg.GetRescanInterval() + 500)) {
			TestFail("rescan %d started %lld msec after the previous one, rescan_interval is %d", m_step + 1, dt, m_drvCfg.GetRescanInterval());
		}
	}
	m_lastScanT = scanT;

	int rc = OWFSDriverFS::Rescan();

	++m_step;
	syslog(LOG_INFO, "TEST: step %d", m_step);
	if (m_step > TEST_STEPS) {
		TestFail("unexpected rescan %d", m_step);
		EnqueueCtl(EEvtCtl::ECTL_STOP);
		return rc;
	}
	CheckWindow(m_step - 1);
	string states;
	for (auto &p : m_devPool) {
		if (!states.empty()) {
			states += ' ';
		}
		states.append(p.first).append(":").append(1, "ANWCED"[p.second->m_existance]);
		states.append("/").append(to_string(p.second->m_pollGen)).append("/").append(to_string(p.second->m_rescanCount));
	}
	syslog(LOG_INFO, "TEST: devices after rescan %d [%s]", m_step, states.c_str());
	if (states != ExpStates[m_step - 1]) {
		TestFail("devices after rescan %d [%s] instead of [%s]", m_step, states.c_str(), ExpStates[m_step - 1]);
	}
	switch (m_step) {
	case 1: Step1(); break;
	case 2: Step2(); break;
	case 3: Step3(); break;
	case 4: Step4(); break;
	case 5: Step5(); break;
	}
	return rc;
}

//
// step 1: mqtt writes to 99.000000000000, write error of 98.0000000000a1, control file of 98.0000000000b1 appears
//
void TestDriverFS::Step1() {
	OWDeviceData *d0 = FindDevice(DevId0), *ds = FindDevice(DevIdS);
	// devices which have no source of data after the 1st rescan: the persistent ones given by name are published as not
	// working (meta topics, errors by the access modes of the controls, subscriptions); the device which is not persistent
	// (its directory is found, but it can not be verified) and the one with a configuration error are not published
	string what = "devices without a source after rescan 1";
	syslog(LOG_INFO, "TEST: %s", what.c_str());
	for (const char *id : {"97.0000000000c1", "97.0000000000c2"}) {
		OWDeviceData *d = FindDevice(id);
		if (d == NULL) {
			TestFail("%s: device [%s] is not known to the driver", what.c_str(), id);
		} else {
			CheckInactivePublished(what, m_mqtt, d);
		}
	}
	CheckDeviceUnpublished(what, m_mqtt, DevIdL);
	CheckDeviceUnpublished(what, m_mqtt, "99.000000000003");
	CheckDeviceUnpublished(what, m_mqtt, "97.0000000000d1");
	syslog(LOG_INFO, "TEST: only payloadlen bytes of mqtt payload are used: [4321] has to be written as 2874");
	m_mqtt.FeedMessage(d0->m_controls.at("int-control").m_mqttListenTopic, "4321XYZ", 4);
	syslog(LOG_INFO, "TEST: edge control is switched with 0 and 1 by mqtt");
	m_mqtt.FeedMessage(d0->m_controls.at("separate-control").m_mqttListenTopic, "0", 1);
	syslog(LOG_INFO, "TEST: write error deactivates the device");
	RemoveTestFile(ds->m_controls.at("rw").m_owfsWriteFName);
	m_mqtt.FeedMessage(ds->m_controls.at("rw").m_mqttListenTopic, "5", 1);
	syslog(LOG_INFO, "TEST: control file of the device which has failed verification appears");
	WriteTestFile(DevFile(DevIdL, "ro"), "42");
}

//
// step 2: the removed control file is back, invalid mqtt messages, control files of 99.000000000000 change
//
void TestDriverFS::Step2() {
	OWDeviceData *d0 = FindDevice(DevId0), *ds = FindDevice(DevIdS);
	const string &intTopic = d0->m_controls.at("int-control").m_mqttListenTopic;
	syslog(LOG_INFO, "TEST: control file of the absent device is restored with a value longer than its init_val");
	WriteTestFile(ds->m_controls.at("rw").m_owfsReadFName, "345");
	syslog(LOG_INFO, "TEST: empty mqtt message is dropped on receive");
	m_mqtt.FeedMessage(intTopic, "", 0);
	syslog(LOG_INFO, "TEST: mqtt message without payload is rejected by processing");
	struct mosquitto_message mm;
	memset(&mm, 0, sizeof(mm));
	mm.topic = (char*)intTopic.c_str();
	EnqueueMQTTData(&mm);
	syslog(LOG_INFO, "TEST: mqtt message for unknown topic is ignored");
	m_mqtt.FeedMessage(m_drvCfg.GetTopicBase() + DevId0 + "/controls/nosuch/on", "1", 1);
	syslog(LOG_INFO, "TEST: mqtt value with trailing garbage is rejected");
	m_mqtt.FeedMessage(intTopic, "123abc", 6);
	syslog(LOG_INFO, "Refeeding dev0 by filechange");
	UpdateDeviceControls(d0, m_cnt);
	syslog(LOG_INFO, "Feeding dev0 control");
	UpdateDeviceControl(d0, "./test/99.000000000000/int-control2", "1549561034");
}

//
// step 3: init_val written by reactivation replaces the whole previous value ("345" of step 2),
// 98.0000000000b1 and a control file of 99.000000000001 disappear
//
void TestDriverFS::Step3() {
	OWDeviceData *d1 = FindDevice(DevId1), *ds = FindDevice(DevIdS);
	const string &rw = ds->m_controls.at("rw").m_owfsWriteFName;
	string v = ReadTestFile(rw);
	syslog(LOG_INFO, "TEST: control [%s] of the reactivated device contains [%s]", rw.c_str(), v.c_str());
	if (v != "7") {
		TestFail("init_val is not written by reactivation or does not replace the previous value: [%s] contains [%s] instead of [7]", rw.c_str(), v.c_str());
	}
	syslog(LOG_INFO, "TEST: working device disappears");
	RemoveTestFile(DevFile(DevIdL, "ro"));
	RemoveTestDir(DevFile(DevIdL));
	syslog(LOG_INFO, "TEST: control file of the working device disappears");
	RemoveTestFile(d1->m_controls.at("float-control").m_owfsReadFName);
}

//
// step 4: the rest of 99.000000000001 disappears
//
void TestDriverFS::Step4() {
	OWDeviceData *d1 = FindDevice(DevId1);
	RemoveDeviceControls(d1);
	RemoveDeviceDir(d1);
}

//
// step 5: stop after the last polls, before the next rescan
//
void TestDriverFS::Step5() {
	// devices which have worked stay published when they stop working, persistent or not: the one which has lost
	// its control files (step 3, 4) and the one which is not persistent and is lost by this rescan
	string what = "devices which have stopped working";
	syslog(LOG_INFO, "TEST: %s", what.c_str());
	CheckInactivePublished(what, m_mqtt, FindDevice(DevId1));
	CheckInactivePublished(what, m_mqtt, FindDevice(DevIdL));
	EnqueueCtl(EEvtCtl::ECTL_STOP, milliseconds(800));
}


//
// a configuration with an invalid value of a parameter is rejected; cfgFmt is the configuration with %d for the value
//
void CheckConfigRejected(const string &basePath, const char *param, int value, const char *cfgFmt) {
	string fname = basePath + "/bad_" + param + ".json";
	char buf[256];
	snprintf(buf, sizeof(buf), cfgFmt, value);
	WriteTestFile(fname, buf);
	DrvConfig badCfg;
	if (badCfg.Load(fname) >= 0) {
		TestFail("config with %s %d is accepted", param, value);
	} else {
		syslog(LOG_INFO, "TEST: config with %s %d is rejected", param, value);
	}
	RemoveTestFile(fname);
}

//
// rescan_interval has to be a positive period, retries has to be a positive number of attempts (it is checked
// in a device template that is not the first one): configurations with 0 or a negative value are rejected
//
void CheckInvalidConfigs(const string &basePath) {
	static const char *rescanCfg = "{ \"rescan_interval\": %d, \"devices\": [ { \"id\": \".*\" } ] }";
	static const char *retriesCfg = "{ \"devices\": [ { \"id\": \".*\" }, { \"id\": \"99[.].*\", \"retries\": %d } ] }";
	CheckConfigRejected(basePath, "rescan_interval", 0, rescanCfg);
	CheckConfigRejected(basePath, "rescan_interval", -1, rescanCfg);
	CheckConfigRejected(basePath, "retries", 0, retriesCfg);
	CheckConfigRejected(basePath, "retries", -1, retriesCfg);
}


//
// Load() of a configuration text (written to a file in base path)
//
static int LoadConfigText(DrvConfig &cfg, const string &basePath, const string &text) {
	string fname = basePath + "/cfg_check.json";
	WriteTestFile(fname, text.c_str());
	int rc = cfg.Load(fname);
	RemoveTestFile(fname);
	return rc;
}

//
// a configuration text with an invalid value is rejected by Load() (and does not crash it)
//
static void CheckConfigTextRejected(const string &basePath, const char *what, const string &text) {
	DrvConfig cfg;
	if (LoadConfigText(cfg, basePath, text) >= 0) {
		TestFail("config with %s is accepted", what);
	} else {
		syslog(LOG_INFO, "TEST: config with %s is rejected", what);
	}
}

//
// configuration of device dev made from a configuration text: GetOWDeviceConfig() result has to be the expected one
// (-2: the text is not loaded)
//
static int CheckDeviceConfigText(const string &basePath, const char *what, const string &text, OWDeviceData &dev, int expRc) {
	DrvConfig cfg;
	int rc = (LoadConfigText(cfg, basePath, text) < 0) ? -2 : cfg.GetOWDeviceConfig(&dev);
	syslog(LOG_INFO, "TEST: device [%s] config with %s: rc %d", dev.m_id.c_str(), what, rc);
	if (rc != expRc) {
		TestFail("device [%s] config with %s: rc %d instead of %d", dev.m_id.c_str(), what, rc, expRc);
	}
	return rc;
}

// text of an optional configuration value ("<none>" if it is not assigned)
template <typename T> static string OptText(const OptVal<T> &v) {
	if (!v.Assigned()) {
		return "<none>";
	}
	ostringstream s;
	s << v.Get();
	return s.str();
}

// configuration text of the only device template "99.*" with the given parameters
static string DevConfigText(const string &devParams) {
	return "{ \"devices\": [ { \"id\": \"99.*\", " + devParams + " } ] }";
}

// device template "99.*" with the only control "c" of the given parameters
static string CtlConfigText(const string &ctlParams) {
	return DevConfigText("\"controls\": [ { \"name\": \"c\", " + ctlParams + " } ]");
}

//
// device 99.1 configured with the only control "c" of the given parameters
//
static int CheckControlConfig(const string &basePath, const char *what, const string &ctlParams, OWDeviceData &dev, int expRc) {
	return CheckDeviceConfigText(basePath, what, CtlConfigText(ctlParams), dev, expRc);
}

//
// Configuration parsing:
//  - Load() rejects entries of devices and controls which are not objects, and errors of jsoncpp do not crash it
//  - "read" and "write" can be strings, integers or booleans; a value is checked when the configuration is loaded:
//    an integer for "read", an integer or exactly "level", "edge", "fall" with a non-empty file name for "write";
//    they have no defaults: a control without one of them (in its device and templates) is a configuration error
//    which names the control and the missing parameter
//  - "mult", "div" and "offset" can be numbers as well as strings
//  - controls of a device have different mqtt_names (the default one is the control name, templates are applied first),
//    "Time" is the topic of the time stamp
//  - formats of a control have exactly one conversion of the value type, without '*', length modifiers and %n; their length
//    is not limited; a string conversion of a text sscanf format gets width MAX_TEXT_TXT_LEN if it has none
//  - mqtt_qos of a device (the last template which has it) is the QoS of its controls which do not have mqtt_qos in any
//    template; topics of the device get the highest QoS of its controls; mqtt_qos is 0, 1 or 2
//  - mqtt_retain of a device is inherited by the controls the same way (the default is 1); mqtt_retain is 0 or 1
//  - mqtt_max and mqtt_min can be numbers (real ones too) or strings: they are published as text
//  - disabled 1 of a device (inherited like other device parameters) makes it ignored: it is not configured at all;
//    disabled is 0 or 1
//
void CheckConfigParsing(const string &basePath) {
	// entries which are not objects, invalid flags and scaling values are rejected by Load()
	static const struct { const char *what, *text; } rejected[] = {
		{ "device which is not an object", "{ \"devices\": [ 1 ] }" },
		{ "control which is not an object", "{ \"devices\": [ { \"id\": \".*\", \"controls\": [ \"c\" ] } ] }" },
		{ "read [yes]", NULL }, { "read 1.5", NULL }, { "read [1x]", NULL }, { "read []", NULL }, { "read array", NULL },
		{ "write [lvl,ctl]", NULL }, { "write [levelx,ctl]", NULL }, { "write [level,]", NULL }, { "write 2.5", NULL },
		{ "mult true", NULL }, { "div array", NULL }
	};
	static const char *rejectedCtl[] = {
		"\"read\": \"yes\"", "\"read\": 1.5", "\"read\": \"1x\"", "\"read\": \"\"", "\"read\": [ 1 ]",
		"\"read\": 1, \"write\": \"lvl,ctl\"", "\"read\": 1, \"write\": \"levelx,ctl\"", "\"read\": 1, \"write\": \"level,\"",
		"\"read\": 1, \"write\": 2.5",
		"\"data_type\": \"int\", \"read\": 1, \"write\": 0, \"mult\": true", "\"data_type\": \"float\", \"read\": 1, \"write\": 0, \"div\": [ 2 ]"
	};
	size_t ctlIdx = 0;
	for (auto &r : rejected) {
		CheckConfigTextRejected(basePath, r.what, (r.text != NULL) ? string(r.text) : CtlConfigText(rejectedCtl[ctlIdx++]));
	}

	// flags of all the forms
	static const struct { const char *params; int read, write; ControlCvt::SeparateWriteControl swc; const char *swcName; } flags[] = {
		{ "\"read\": 1, \"write\": true", 1, 1, ControlCvt::SWC_NONE, "" },
		{ "\"read\": true, \"write\": 0", 1, 0, ControlCvt::SWC_NONE, "" },
		{ "\"read\": \"1\", \"write\": false", 1, 0, ControlCvt::SWC_NONE, "" },
		{ "\"read\": false, \"write\": \"edge,c-sw\"", 0, 1, ControlCvt::SWC_EDGE, "c-sw" },
		{ "\"read\": 0, \"write\": \"level,c-sw\"", 0, 1, ControlCvt::SWC_LEVEL, "c-sw" },
		{ "\"read\": \"2\", \"write\": \"fall,c-sw\"", 2, 1, ControlCvt::SWC_FALL, "c-sw" }
	};
	for (auto &f : flags) {
		OWDeviceData dev("99.1");
		string what = string("flags ") + f.params;
		if (CheckControlConfig(basePath, what.c_str(), string("\"data_type\": \"int\", ") + f.params, dev, 1) > 0) {
			const OWControlConfig &cc = dev.m_controls.at("c").m_ccfg;
			if ((cc.m_read != f.read) || (cc.m_write != f.write) || (cc.m_swc != f.swc) || (cc.m_separateWriteControlName != f.swcName)) {
				TestFail("%s: read %d, write %d, separate write control %d [%s] instead of %d, %d, %d [%s]", what.c_str(),
						cc.m_read, cc.m_write, cc.m_swc, cc.m_separateWriteControlName.c_str(), f.read, f.write, f.swc, f.swcName);
			}
		}
	}

	// a missing flag: the device is not configured, the error of the control configuration tells what is missing
	static const struct { const char *params, *expErr; } missing[] = {
		{ "\"read\": 1", "control [c]: \"write\" is specified neither for the control nor for it in a matching template" },
		{ "\"write\": 1", "control [c]: \"read\" is specified neither for the control nor for it in a matching template" },
		{ "\"data_type\": \"int\"", "control [c]: \"read\" is specified neither for the control nor for it in a matching template" }
	};
	for (auto &m : missing) {
		string what = string("control with ") + m.params + " only";
		OWDeviceData dev("99.1");
		CheckControlConfig(basePath, what.c_str(), m.params, dev, -1);
		DrvConfig cfg;
		string err = "<no error>";
		if (LoadConfigText(cfg, basePath, CtlConfigText(m.params)) >= 0) {
			OWDeviceData d("99.1");
			try {
				d = cfg.m_devices.at("99.*"); // device configuration made from the template
			} catch (const string &e) {
				err = e;
			}
		}
		syslog(LOG_INFO, "TEST: %s: error [%s]", what.c_str(), err.c_str());
		if (err != m.expErr) {
			TestFail("%s: error [%s] instead of [%s]", what.c_str(), err.c_str(), m.expErr);
		}
	}
	{
		OWDeviceData dev("99.1");
		if (CheckDeviceConfigText(basePath, "read and write from different templates",
				"{ \"devices\": [ { \"id\": \".*\", \"controls\": [ { \"name\": \"c\", \"read\": 1 } ] },"
				" { \"id\": \"99.*\", \"controls\": [ { \"name\": \"c\", \"write\": \"edge,c-sw\" } ] } ] }", dev, 1) > 0) {
			const OWControlConfig &cc = dev.m_controls.at("c").m_ccfg;
			if ((cc.m_read != 1) || (cc.m_write != 1) || (cc.m_swc != ControlCvt::SWC_EDGE)) {
				TestFail("read and write from different templates: read %d, write %d, separate write control %d instead of 1, 1, %d",
						cc.m_read, cc.m_write, cc.m_swc, ControlCvt::SWC_EDGE);
			}
		}
	}

	// scaling coefficients given as numbers
	{
		OWDeviceData dev("99.1");
		if (CheckControlConfig(basePath, "float scaling numbers", "\"data_type\": \"float\", \"read\": 1, \"write\": 0, \"mult\": 100, \"div\": 13.2, \"offset\": -10",
				dev, 1) > 0) {
			ControlCvtFloat *cf = (ControlCvtFloat *)dev.m_controls.at("c").m_ccfg.m_controlCvt.get();
			if (!cf->m_transform || (cf->m_mult != 100.0f) || (cf->m_div != 13.2f) || (cf->m_offs != -10.0f)) {
				TestFail("float scaling numbers: transform %d, mult %f, div %f, offs %f instead of 1, 100, 13.2, -10",
						cf->m_transform, cf->m_mult, cf->m_div, cf->m_offs);
			}
		}
	}
	{
		OWDeviceData dev("99.1");
		if (CheckControlConfig(basePath, "int scaling numbers", "\"data_type\": \"int\", \"read\": 1, \"write\": 0, \"mult\": 10, \"div\": 4, \"offset\": -100",
				dev, 1) > 0) {
			ControlCvtInt *ci = (ControlCvtInt *)dev.m_controls.at("c").m_ccfg.m_controlCvt.get();
			if (!ci->m_transform || (ci->m_mult != 10) || (ci->m_div != 4) || (ci->m_offs != -100)) {
				TestFail("int scaling numbers: transform %d, mult %d, div %d, offs %d instead of 1, 10, 4, -100",
						ci->m_transform, ci->m_mult, ci->m_div, ci->m_offs);
			}
		}
	}
	{
		OWDeviceData dev("99.1");
		CheckControlConfig(basePath, "int scaling fractional number", "\"data_type\": \"int\", \"read\": 1, \"write\": 0, \"div\": 2.5", dev, -1);
	}
	{
		OWDeviceData dev("99.1");
		CheckControlConfig(basePath, "float scaling zero number", "\"data_type\": \"float\", \"read\": 1, \"write\": 0, \"mult\": 0", dev, -1);
	}

	// mqtt_names of the controls of a device
	static const struct { const char *what, *devParams; int expRc; } names[] = {
		{ "the same mqtt_name of two controls",
			"\"controls\": [ { \"name\": \"a\", \"read\": 1, \"write\": 0, \"mqtt_name\": \"x\" }, { \"name\": \"b\", \"read\": 1, \"write\": 0, \"mqtt_name\": \"x\" } ]", -1 },
		{ "mqtt_name equal to the name of another control",
			"\"controls\": [ { \"name\": \"a\", \"read\": 1, \"write\": 0, \"mqtt_name\": \"b\" }, { \"name\": \"b\", \"read\": 1, \"write\": 0 } ]", -1 },
		{ "different mqtt_names",
			"\"controls\": [ { \"name\": \"a\", \"read\": 1, \"write\": 0, \"mqtt_name\": \"b\" }, { \"name\": \"b\", \"read\": 1, \"write\": 0, \"mqtt_name\": \"a\" } ]", 1 },
		{ "mqtt_name Time with time stamps",
			"\"controls\": [ { \"name\": \"a\", \"read\": 1, \"write\": 0, \"mqtt_name\": \"Time\" } ]", -1 },
		{ "control Time with time stamps",
			"\"controls\": [ { \"name\": \"Time\", \"read\": 1, \"write\": 0 } ]", -1 },
		{ "mqtt_name Time without time stamps",
			"\"time_stamp\": 0, \"controls\": [ { \"name\": \"a\", \"read\": 1, \"write\": 0, \"mqtt_name\": \"Time\" } ]", 1 }
	};
	for (auto &n : names) {
		OWDeviceData dev("99.1");
		CheckDeviceConfigText(basePath, n.what, DevConfigText(n.devParams), dev, n.expRc);
	}
	// the same mqtt_name from two templates: only a device of both templates has it
	static const char *twoTemplates = "{ \"devices\": ["
			" { \"id\": \".*\", \"controls\": [ { \"name\": \"a\", \"read\": 1, \"write\": 0, \"mqtt_name\": \"x\" } ] },"
			" { \"id\": \"99.*\", \"controls\": [ { \"name\": \"b\", \"read\": 1, \"write\": 0, \"mqtt_name\": \"x\" } ] } ] }";
	{
		OWDeviceData dev("99.1");
		CheckDeviceConfigText(basePath, "the same mqtt_name from two templates", twoTemplates, dev, -1);
	}
	{
		OWDeviceData dev("98.1");
		CheckDeviceConfigText(basePath, "mqtt_name from one of two templates", twoTemplates, dev, 1);
	}

	// invalid formats
	static const struct { const char *type, *fmt, *val; } badFmts[] = {
		{ "float", "read_fmt", "%lf" },        // length modifier: double into float
		{ "int", "read_fmt", "%d%d" },         // two conversions
		{ "int", "receive_fmt", "%*d" },       // assignment suppression
		{ "int", "read_fmt", "%d%n" },         // %n
		{ "int", "read_fmt", "value" },        // no conversion
		{ "int", "publish_fmt", "%s" },        // int as a string pointer
		{ "int", "write_fmt", "%5.*d" },       // precision argument
		{ "int", "write_fmt", "%1$d" },        // positional argument
		{ "float", "write_fmt", "%d" },        // double as int
		{ "float", "publish_fmt", "%.2f%" },   // incomplete conversion
		{ "text", "publish_fmt", "%d" },       // string pointer as int
		{ "text", "read_fmt", "%200s" },       // width bigger than the value buffer
		{ "text", "receive_fmt", "%0s" },      // zero width
		{ "text", "receive_fmt", "%c" },       // not NUL-terminated
		{ "text", "read_fmt", "%[abc" },       // unterminated scanset
		{ "text", "receive_fmt", "%ls" }       // wide string
	};
	for (auto &b : badFmts) {
		OWDeviceData dev("99.1");
		string what = string(b.type) + " " + b.fmt + " [" + b.val + "]";
		CheckControlConfig(basePath, what.c_str(), string("\"data_type\": \"") + b.type + "\", \"read\": 1, \"write\": 1, \"" + b.fmt + "\": \"" + b.val + "\"",
				dev, -1);
	}

	// a format longer than the former 16-char limit
	{
		OWDeviceData dev("99.1");
		if (CheckControlConfig(basePath, "long float read_fmt", "\"data_type\": \"float\", \"read\": 1, \"write\": 0, \"read_fmt\": \"temperature=%f deg\"", dev, 1) > 0) {
			ControlCvt *cvt = dev.m_controls.at("c").m_ccfg.m_controlCvt.get();
			bool ok = cvt->SetFromRead("temperature=23.5 deg");
			string pub = ok ? cvt->GetToPublish() : "";
			syslog(LOG_INFO, "TEST: long float read_fmt: [temperature=23.5 deg] parsed %d, published [%s]", ok, pub.c_str());
			if (!ok || (pub != "23.50")) {
				TestFail("long float read_fmt: [temperature=23.5 deg] parsed %d, published [%s] instead of 1, [23.50]", ok, pub.c_str());
			}
			if (cvt->SetFromRead("temperature=23.5")) {
				TestFail("long float read_fmt: [temperature=23.5] is parsed without the end of the format");
			}
		}
	}
	// text formats: a string conversion without width gets the width of the value buffer
	{
		OWDeviceData dev("99.1");
		if (CheckControlConfig(basePath, "text formats without width",
				"\"data_type\": \"text\", \"read\": 1, \"write\": 1, \"read_fmt\": \"%%%s\", \"receive_fmt\": \"%[^,]\"", dev, 1) > 0) {
			ControlCvt *cvt = dev.m_controls.at("c").m_ccfg.m_controlCvt.get();
			string fmtRead(cvt->m_fmtRead), fmtRecv(cvt->m_fmtRecv);
			syslog(LOG_INFO, "TEST: text formats without width: read_fmt [%s], receive_fmt [%s]", fmtRead.c_str(), fmtRecv.c_str());
			if ((fmtRead != "%%%" ___n2t(MAX_TEXT_TXT_LEN) "s") || (fmtRecv != "%" ___n2t(MAX_TEXT_TXT_LEN) "[^,]")) {
				TestFail("text formats without width: read_fmt [%s], receive_fmt [%s] instead of [%%%%%%%ds], [%%%d[^,]]",
						fmtRead.c_str(), fmtRecv.c_str(), MAX_TEXT_TXT_LEN, MAX_TEXT_TXT_LEN);
			} else {
				// the long value is fed only to a limited conversion: otherwise it would overflow the value buffer
				string pubRead = cvt->SetFromRead("%abc def") ? cvt->GetToPublish() : "<invalid>";
				string pubShort = cvt->SetFromReceive("ab cd,ef") ? cvt->GetToPublish() : "<invalid>";
				string longVal = PatternText(300);
				string pubLong = cvt->SetFromReceive(longVal.c_str()) ? cvt->GetToPublish() : "<invalid>";
				syslog(LOG_INFO, "TEST: text formats without width: published [%s], [%s], [%s]", pubRead.c_str(), pubShort.c_str(), pubLong.c_str());
				if ((pubRead != "abc") || (pubShort != "ab cd") || (pubLong != longVal.substr(0, MAX_TEXT_TXT_LEN))) {
					TestFail("text formats without width: published [%s], [%s], [%s] instead of [abc], [ab cd] and the first %d chars of the long value",
							pubRead.c_str(), pubShort.c_str(), pubLong.c_str(), MAX_TEXT_TXT_LEN);
				}
			}
		}
	}
	// numeric formats with flags and other conversions
	{
		OWDeviceData dev("99.1");
		if (CheckControlConfig(basePath, "int formats with flags",
				"\"data_type\": \"int\", \"read\": 1, \"write\": 1, \"receive_fmt\": \"%i\", \"publish_fmt\": \"%+05d\", \"write_fmt\": \"%#x\"", dev, 1) > 0) {
			ControlCvt *cvt = dev.m_controls.at("c").m_ccfg.m_controlCvt.get();
			bool ok = cvt->SetFromReceive("0x1a");
			string pub = cvt->GetToPublish(), wr = cvt->GetToWrite();
			syslog(LOG_INFO, "TEST: int formats with flags: [0x1a] parsed %d, published [%s], written [%s]", ok, pub.c_str(), wr.c_str());
			if (!ok || (pub != "+0026") || (wr != "0x1a")) {
				TestFail("int formats with flags: [0x1a] parsed %d, published [%s], written [%s] instead of 1, [+0026], [0x1a]", ok, pub.c_str(), wr.c_str());
			}
		}
	}

	// parameters of controls "a" and "b" of device 99.1 which can be given for a device as well: control templates "ctlParam"
	// in device templates "tmplParam" with the parameter "param" of value "val" (NULL - no parameter)
	auto ctlParam = [](const char *name, const char *param, const char *val) {
		return string("{ \"name\": \"") + name + "\", \"read\": 1, \"write\": 0"
				+ ((val != NULL) ? string(", \"") + param + "\": " + val : string()) + " }";
	};
	auto tmplParam = [](const char *id, const char *param, const char *val, const string &controls) {
		return string("{ \"id\": \"") + id + "\"" + ((val != NULL) ? string(", \"") + param + "\": " + val : string())
				+ ", \"controls\": [ " + controls + " ] }";
	};
	auto cfgText = [](const string &templates) {
		return "{ \"devices\": [ " + templates + " ] }";
	};

	// mqtt_qos of the controls and QoS of the topics of the device
	auto ctl = [&](const char *name, const char *qos) {
		return ctlParam(name, "mqtt_qos", qos);
	};
	auto tmpl = [&](const char *id, const char *qos, const string &controls) {
		return tmplParam(id, "mqtt_qos", qos, controls);
	};
	struct QoSCase { const char *what; string text; int a, b, dev; };
	const QoSCase qosCases[] = {
		{ "no mqtt_qos of the device", cfgText(tmpl("99.*", NULL, ctl("a", NULL) + ", " + ctl("b", "2"))), 0, 2, 2 },
		{ "mqtt_qos of the device", cfgText(tmpl("99.*", "1", ctl("a", NULL) + ", " + ctl("b", "0"))), 1, 0, 1 },
		{ "mqtt_qos of the device in two templates",
			cfgText(tmpl(".*", "2", ctl("b", NULL)) + ", " + tmpl("99.*", "1", ctl("a", NULL))), 1, 1, 1 },
		{ "mqtt_qos of the device in the first template",
			cfgText(tmpl(".*", "2", ctl("b", NULL)) + ", " + tmpl("99.*", NULL, ctl("a", NULL))), 2, 2, 2 },
		{ "mqtt_qos of a control in the first template and of the device in the second one",
			cfgText(tmpl(".*", NULL, ctl("b", "0")) + ", " + tmpl("99.*", "2", ctl("a", NULL))), 2, 0, 2 }
	};
	for (auto &c : qosCases) {
		OWDeviceData dev("99.1");
		if (CheckDeviceConfigText(basePath, c.what, c.text, dev, 1) > 0) {
			int a = dev.m_controls.at("a").m_ccfg.m_mqttQoS, b = dev.m_controls.at("b").m_ccfg.m_mqttQoS;
			syslog(LOG_INFO, "TEST: %s: QoS of control a %d, of control b %d, of the device %d", c.what, a, b, dev.m_devQoS);
			if ((a != c.a) || (b != c.b) || (dev.m_devQoS != c.dev)) {
				TestFail("%s: QoS of control a %d, of control b %d, of the device %d instead of %d, %d, %d", c.what, a, b, dev.m_devQoS, c.a, c.b, c.dev);
			}
		}
	}
	// QoS levels are 0, 1 and 2 only
	const struct { const char *what; string text; } badQoS[] = {
		{ "mqtt_qos 3 of the device", cfgText(tmpl("99.*", "3", ctl("a", NULL))) },
		{ "mqtt_qos -1 of the device", cfgText(tmpl("99.*", "-1", ctl("a", NULL))) },
		{ "mqtt_qos [1] of the device", cfgText(tmpl("99.*", "\"1\"", ctl("a", NULL))) },
		{ "mqtt_qos 3 of a control", cfgText(tmpl("99.*", NULL, ctl("a", "3"))) },
		{ "mqtt_qos -1 of a control", cfgText(tmpl("99.*", NULL, ctl("a", "-1"))) }
	};
	for (auto &b : badQoS) {
		CheckConfigTextRejected(basePath, b.what, b.text);
	}

	// mqtt_retain of the controls: the same inheritance from the device with the default 1
	auto rctl = [&](const char *name, const char *retain) {
		return ctlParam(name, "mqtt_retain", retain);
	};
	auto rtmpl = [&](const char *id, const char *retain, const string &controls) {
		return tmplParam(id, "mqtt_retain", retain, controls);
	};
	struct RetainCase { const char *what; string text; bool a, b; };
	const RetainCase retainCases[] = {
		{ "no mqtt_retain of the device", cfgText(rtmpl("99.*", NULL, rctl("a", NULL) + ", " + rctl("b", "0"))), true, false },
		{ "mqtt_retain of the device", cfgText(rtmpl("99.*", "0", rctl("a", NULL) + ", " + rctl("b", "1"))), false, true },
		{ "mqtt_retain of the device in two templates",
			cfgText(rtmpl(".*", "1", rctl("b", NULL)) + ", " + rtmpl("99.*", "0", rctl("a", NULL))), false, false },
		{ "mqtt_retain of the device in the first template",
			cfgText(rtmpl(".*", "0", rctl("b", NULL)) + ", " + rtmpl("99.*", NULL, rctl("a", NULL))), false, false },
		{ "mqtt_retain of a control in the first template and of the device in the second one",
			cfgText(rtmpl(".*", NULL, rctl("b", "1")) + ", " + rtmpl("99.*", "0", rctl("a", NULL))), false, true }
	};
	for (auto &c : retainCases) {
		OWDeviceData dev("99.1");
		if (CheckDeviceConfigText(basePath, c.what, c.text, dev, 1) > 0) {
			bool a = dev.m_controls.at("a").m_ccfg.m_mqttRetain, b = dev.m_controls.at("b").m_ccfg.m_mqttRetain;
			syslog(LOG_INFO, "TEST: %s: retain of control a %d, of control b %d", c.what, a, b);
			if ((a != c.a) || (b != c.b)) {
				TestFail("%s: retain of control a %d, of control b %d instead of %d, %d", c.what, a, b, c.a, c.b);
			}
		}
	}
	// the retain flag is 0 or 1 only
	const struct { const char *what; string text; } badRetain[] = {
		{ "mqtt_retain 2 of the device", cfgText(rtmpl("99.*", "2", rctl("a", NULL))) },
		{ "mqtt_retain -1 of the device", cfgText(rtmpl("99.*", "-1", rctl("a", NULL))) },
		{ "mqtt_retain [1] of the device", cfgText(rtmpl("99.*", "\"1\"", rctl("a", NULL))) },
		{ "mqtt_retain 2 of a control", cfgText(rtmpl("99.*", NULL, rctl("a", "2"))) },
		{ "mqtt_retain -1 of a control", cfgText(rtmpl("99.*", NULL, rctl("a", "-1"))) }
	};
	for (auto &b : badRetain) {
		CheckConfigTextRejected(basePath, b.what, b.text);
	}

	// mqtt_max and mqtt_min are published as text: an integer, a real number (in the shortest form) or a string as it is
	static const struct { const char *params, *expMax, *expMin; } limits[] = {
		{ "\"mqtt_max\": 125, \"mqtt_min\": -55", "125", "-55" },
		{ "\"mqtt_max\": 85.5, \"mqtt_min\": 0.1", "85.5", "0.1" },
		{ "\"mqtt_max\": \"1.50\", \"mqtt_min\": \"low\"", "1.50", "low" }
	};
	for (auto &l : limits) {
		OWDeviceData dev("99.1");
		string what = string("limits ") + l.params;
		if (CheckControlConfig(basePath, what.c_str(), string("\"data_type\": \"float\", \"read\": 1, \"write\": 0, ") + l.params, dev, 1) > 0) {
			const OWControlConfig &cc = dev.m_controls.at("c").m_ccfg;
			string mx = OptText(cc.m_mqttMax), mn = OptText(cc.m_mqttMin);
			syslog(LOG_INFO, "TEST: %s: max [%s], min [%s]", what.c_str(), mx.c_str(), mn.c_str());
			if ((mx != l.expMax) || (mn != l.expMin)) {
				TestFail("%s: max [%s], min [%s] instead of [%s], [%s]", what.c_str(), mx.c_str(), mn.c_str(), l.expMax, l.expMin);
			}
		}
	}
	CheckConfigTextRejected(basePath, "mqtt_max true", CtlConfigText("\"read\": 1, \"write\": 0, \"mqtt_max\": true"));
	CheckConfigTextRejected(basePath, "mqtt_min array", CtlConfigText("\"read\": 1, \"write\": 0, \"mqtt_min\": [ 1 ]"));

	// a disabled device is not configured at all (GetOWDeviceConfig() gives 0): even an invalid control does not matter
	const string okCtl = ctlParam("a", "read_fmt", NULL), badCtl = ctlParam("a", "read_fmt", "\"%d%d\"");
	const struct { const char *what; string text; int expRc; } disabled[] = {
		{ "disabled device", cfgText(tmplParam("99.*", "disabled", "1", okCtl)), 0 },
		{ "device disabled by a template", cfgText(tmplParam(".*", "disabled", "1", okCtl) + ", " + tmplParam("99.*", NULL, NULL, okCtl)), 0 },
		{ "device enabled back", cfgText(tmplParam(".*", "disabled", "1", okCtl) + ", " + tmplParam("99.*", "disabled", "0", okCtl)), 1 },
		{ "disabled device with an invalid control", cfgText(tmplParam("99.*", "disabled", "1", badCtl)), 0 },
		{ "enabled device with an invalid control", cfgText(tmplParam("99.*", "disabled", "0", badCtl)), -1 }
	};
	for (auto &d : disabled) {
		OWDeviceData dev("99.1");
		if ((CheckDeviceConfigText(basePath, d.what, d.text, dev, d.expRc) == 0) && !dev.m_controls.empty()) {
			TestFail("%s: %zu controls are configured", d.what, dev.m_controls.size());
		}
	}
	const struct { const char *what; string text; } badDisabled[] = {
		{ "disabled 2", cfgText(tmplParam("99.*", "disabled", "2", okCtl)) },
		{ "disabled -1", cfgText(tmplParam("99.*", "disabled", "-1", okCtl)) },
		{ "disabled [1]", cfgText(tmplParam("99.*", "disabled", "\"1\"", okCtl)) }
	};
	for (auto &b : badDisabled) {
		CheckConfigTextRejected(basePath, b.what, b.text);
	}
}


//
// OWNET driver check. owserver is emulated by stub OWNET_* functions over the files in base_path: a path is present
// if its file exists, lread reads the file, lwrite writes it, dirprocess lists the device dirs of the check as full paths
// along with entries of owserver which are not devices. OWNET_present, OWNET_lread and OWNET_lwrite calls are counted
// per path, and calls for one path can be made to fail. Init() of the driver does not load libownet when OWNET_init_p
// is already set.
//
extern decltype(&OWNET_init) OWNET_init_p;
extern decltype(&OWNET_dirprocess) OWNET_dirprocess_p;
extern decltype(&OWNET_present) OWNET_present_p;
extern decltype(&OWNET_lread) OWNET_lread_p;
extern decltype(&OWNET_lwrite) OWNET_lwrite_p;
extern decltype(&OWNET_close) OWNET_close_p;
extern decltype(&OWNET_finish) OWNET_finish_p;

static const char *DevIdOW1 = "97.0000000000c1"; // write-only controls: "wo" without init_val, then separate switched "x-edge"
static const char *DevIdOW2 = "97.0000000000c2"; // "a-rw" with init_val, then write-only "b-wo" without init_val
static const char *DevIdOWD = "97.0000000000d1"; // disabled, with "a-rw" with init_val: found by the rescan, but ignored

static struct {
	string base;              // base path prefix, stripped from the paths of the counters
	map<string, int> present; // OWNET_present calls per path
	map<string, int> lread;   // OWNET_lread calls per path
	map<string, int> lwrite;  // OWNET_lwrite calls per path
	int dirprocess;           // OWNET_dirprocess calls
	string failPath;          // calls for this path fail:
	int failPresent;          //   number of failing OWNET_present calls (-1: all of them)
	int failRead;             //   number of failing OWNET_lread calls (-1: all of them)
	int failWrite;            //   number of failing OWNET_lwrite calls (-1: all of them)
} OwStub;

static string OwStubRel(const char *path) {
	string s(path);
	if (s.compare(0, OwStub.base.length(), OwStub.base) == 0) {
		s.erase(0, OwStub.base.length());
	}
	return s;
}

// is this call for the path an injected failure; cnt is the number of the remaining ones (-1: unlimited)
static bool OwStubFails(const string &rel, int &cnt) {
	if ((cnt == 0) || (rel != OwStub.failPath)) {
		return false;
	}
	if (cnt > 0) {
		--cnt;
	}
	return true;
}

static OWNET_HANDLE OwStubInit(const char *server) {
	syslog(LOG_INFO, "OWNET stub: init [%s]", server);
	return 1;
}

//
// owserver lists its own entries (bus.0 etc.) along with the devices; only the device dirs of this check (97.*)
// are visible to the emulated owserver. Returns the number of the listed entries
//
static int OwStubDirprocess(OWNET_HANDLE h, const char *path, void (*dirfunc)(void *, const char *), void *v) {
	++OwStub.dirprocess;
	DIR *dir = opendir(path);
	if (dir == NULL) {
		return -errno;
	}
	string base(path);
	int cnt = 0;
	for (const char *e : {"bus.0", "settings", "uncached"}) {
		dirfunc(v, (base + "/" + e).c_str());
		++cnt;
	}
	struct dirent *ent;
	while ((ent = readdir(dir)) != NULL) {
		if (strncmp(ent->d_name, "97.", 3) == 0) {
			dirfunc(v, (base + "/" + ent->d_name).c_str());
			++cnt;
		}
	}
	closedir(dir);
	return cnt;
}

static int OwStubPresent(OWNET_HANDLE h, const char *path) {
	string rel = OwStubRel(path);
	++OwStub.present[rel];
	if (OwStubFails(rel, OwStub.failPresent)) {
		syslog(LOG_INFO, "OWNET stub: present [%s] - injected exchange failure", rel.c_str());
		return 1; // OWNET_present returns 1 when the exchange with owserver has failed
	}
	return (access(path, F_OK) == 0) ? 0 : -1; // owserver rejects a path it can not resolve
}

static int OwStubLread(OWNET_HANDLE h, const char *path, char *buf, size_t size, off_t offset) {
	string rel = OwStubRel(path);
	++OwStub.lread[rel];
	if (OwStubFails(rel, OwStub.failRead)) {
		syslog(LOG_INFO, "OWNET stub: lread [%s] - injected read failure", rel.c_str());
		return -EIO;
	}
	int fd = open(path, O_RDONLY);
	if (fd < 0) {
		return -errno;
	}
	ssize_t l = pread(fd, buf, size, offset);
	int e = errno;
	close(fd);
	return (l < 0) ? -e : (int)l;
}

static int OwStubLwrite(OWNET_HANDLE h, const char *path, const char *val, size_t size, off_t offset) {
	string rel = OwStubRel(path);
	++OwStub.lwrite[rel];
	if (OwStubFails(rel, OwStub.failWrite)) {
		syslog(LOG_INFO, "OWNET stub: lwrite [%s] - injected write failure", rel.c_str());
		return -EIO;
	}
	int fd = open(path, O_WRONLY | O_TRUNC);
	if (fd < 0) {
		return -errno;
	}
	ssize_t l = pwrite(fd, val, size, offset);
	int e = errno;
	close(fd);
	return (l == (ssize_t)size) ? 0 : ((l < 0) ? -e : -EIO);
}

static void OwStubClose(OWNET_HANDLE h) {
	syslog(LOG_INFO, "OWNET stub: close %d", h);
}

static void OwStubFinish(void) {
	syslog(LOG_INFO, "OWNET stub: finish");
}

static void OwStubReset() {
	OwStub.present.clear();
	OwStub.lread.clear();
	OwStub.lwrite.clear();
	OwStub.dirprocess = 0;
}

//
// result of a driver call and OWNET calls per path made by it have to be the expected ones; injected failures are reset
//
static void CheckOwnetCalls(const string &what, int rc, int expRc, const char *expPresent, const char *expReads, const char *expWrites) {
	string present = CountersStr(OwStub.present), reads = CountersStr(OwStub.lread), writes = CountersStr(OwStub.lwrite);
	syslog(LOG_INFO, "TEST: ownet %s: rc %d, present [%s], lread [%s], lwrite [%s]", what.c_str(), rc, present.c_str(), reads.c_str(), writes.c_str());
	if ((rc != expRc) || (present != expPresent) || (reads != expReads) || (writes != expWrites)) {
		TestFail("ownet %s: rc %d, present [%s], lread [%s], lwrite [%s] instead of rc %d, present [%s], lread [%s], lwrite [%s]",
				what.c_str(), rc, present.c_str(), reads.c_str(), writes.c_str(), expRc, expPresent, expReads, expWrites);
	}
	OwStub.failPath.clear();
	OwStub.failPresent = 0;
	OwStub.failRead = 0;
	OwStub.failWrite = 0;
}

//
// VerifyControls() call of the OWNET driver
//
static void CheckOwnetCase(OWFSDriverOWNET &drv, OWDeviceData *dev, bool init, const char *what,
		int expRc, const char *expPresent, const char *expWrites) {
	OwStubReset();
	int rc = drv.VerifyControls(dev, init);
	CheckOwnetCalls(string("verify ") + what, rc, expRc, expPresent, "", expWrites);
}

//
// ReadControl() call of the OWNET driver: the data read have to be the expected ones too
//
static void CheckOwnetRead(OWFSDriverOWNET &drv, const string &fname, int retries, const char *what,
		int expRc, const char *expData, const char *expPresent, const char *expReads) {
	char buf[32];
	OwStubReset();
	int rc = drv.ReadControl(fname.c_str(), buf, sizeof(buf) - 1, retries);
	string data = (rc > 0) ? string(buf, rc) : string();
	if (data != expData) {
		TestFail("ownet read %s: data [%s] instead of [%s]", what, data.c_str(), expData);
	}
	CheckOwnetCalls(string("read ") + what, rc, expRc, expPresent, expReads, "");
}

//
// WriteControl() call of the OWNET driver
//
static void CheckOwnetWrite(OWFSDriverOWNET &drv, const string &fname, const char *val, int retries, const char *what,
		int expRc, const char *expPresent, const char *expWrites) {
	OwStubReset();
	int rc = drv.WriteControl(fname.c_str(), val, retries);
	CheckOwnetCalls(string("write ") + what, rc, expRc, expPresent, "", expWrites);
}

//
// OWNET driver of the mqtt reconnection checks: RunTillRescan() runs Mainloop() till a rescan event, which does the test
// action instead of the rescan and stops the driver. So the action is done by the driver thread after the events
// scheduled before the rescan and before the clean up of the topics by Mainloop()
//
class TestDriverOWNET : public OWFSDriverOWNET {
public:
	TestDriverOWNET(DrvConfig &c, MQTTEmulator &mqtt) : OWFSDriverOWNET(NULL, c, mqtt) {}
	virtual ~TestDriverOWNET() {}

	virtual int Rescan() {
		if (!m_action) {
			return OWFSDriverOWNET::Rescan();
		}
		syslog(LOG_INFO, "TEST: rescan replaced by the test action");
		m_action();
		m_action = nullptr;
		EnqueueCtl(EEvtCtl::ECTL_STOP);
		return 1;
	}

	// the rescan event is scheduled already (after < 0) or is to come "after" msec later
	void RunTillRescan(int after, const function<void()> &action) {
		m_action = action;
		if (after >= 0) {
			EnqueueCtl(EEvtCtl::ECTL_RESCAN, milliseconds(after));
		}
		std::thread t(&OWFSDriver::Mainloop, this);
		t.join();
		if (m_action) {
			TestFail("ownet mqtt reconnection: the test action is not done");
			m_action = nullptr;
		}
	}

private:
	function<void()> m_action;
};

static string TopicPayload(const map<string, string> &payloads, const string &topic) {
	auto p = payloads.find(topic);
	return (p != payloads.end()) ? p->second : string("<none>");
}

static void CheckTopic(const string &what, const map<string, string> &payloads, const string &topic, const string &exp) {
	string v = TopicPayload(payloads, topic);
	if (v != exp) {
		TestFail("%s: [%s] contains [%s] instead of [%s]", what.c_str(), topic.c_str(), v.c_str(), exp.c_str());
	}
}

// the meta topics and the error topics (they contain err) of the device
// error of a control of a published device which is not working: by the access mode of the control
static const char *ExpAccessError(const OWControlConfig &cc) {
	if (cc.m_read && cc.m_write) {
		return "rw";
	}
	return cc.m_read ? "r" : "w";
}

// the meta topics of a published device and the error topics of all its controls: empty for a working device,
// the errors by the access modes for a device which is not working
static void CheckDeviceTopics(const string &what, const map<string, string> &payloads, OWDeviceData *d, bool working) {
	for (auto &mp : d->m_mqttParams) {
		CheckTopic(what, payloads, mp.first, mp.second);
	}
	for (auto &cp : d->m_controls) {
		if (cp.second.m_mqttErrorTopic.empty()) {
			TestFail("%s: control [%s] of device [%s] has no error topic", what.c_str(), cp.first.c_str(), d->m_id.c_str());
		} else {
			CheckTopic(what, payloads, cp.second.m_mqttErrorTopic, working ? "" : ExpAccessError(cp.second.m_ccfg));
		}
	}
}

// topics (published ones, then subscriptions) of the device in the broker
static string DeviceTopics(const MQTTEmulator &mqtt, const string &devId, bool nonEmptyOnly = false) {
	string mqttName = string("owfs-") + devId + "/", topics;
	for (auto &p : mqtt.m_lastPayload) {
		if ((p.first.find(mqttName) != string::npos) && (!nonEmptyOnly || !p.second.empty())) {
			topics.append(topics.empty() ? "" : " ").append(p.first.substr(p.first.find(mqttName) + mqttName.length()));
		}
	}
	for (auto &t : mqtt.m_subscribed) {
		if (t.find(mqttName) != string::npos) {
			topics.append(topics.empty() ? "" : " ").append(t.substr(t.find(mqttName) + mqttName.length()));
		}
	}
	return topics;
}

// a device which has never been published has neither topics nor subscriptions
static void CheckDeviceUnpublished(const string &what, const MQTTEmulator &mqtt, const string &devId) {
	string topics = DeviceTopics(mqtt, devId);
	if (!topics.empty()) {
		TestFail("%s: device [%s] is not to be published, but has topics [%s]", what.c_str(), devId.c_str(), topics.c_str());
	}
}

// after the stop of the driver all the topics of a published device are removed (empty) but the time stamp, and it has no subscriptions
static void CheckDeviceRemoved(const string &what, const MQTTEmulator &mqtt, const string &devId, const char *expLeft) {
	string left = DeviceTopics(mqtt, devId, true);
	syslog(LOG_INFO, "TEST: %s: device [%s] has left [%s]", what.c_str(), devId.c_str(), left.c_str());
	if (left != expLeft) {
		TestFail("%s: device [%s] has left [%s] instead of [%s]", what.c_str(), devId.c_str(), left.c_str(), expLeft);
	}
}

// subscriptions of the devices whose ids start with idPrefix
static set<string> SubscriptionsOf(const MQTTEmulator &mqtt, const string &idPrefix) {
	set<string> subscr;
	for (auto &t : mqtt.m_subscribed) {
		if (t.find(string("owfs-") + idPrefix) != string::npos) {
			subscr.insert(t);
		}
	}
	return subscr;
}

// QoS of the last publication or subscription of the topic (-1 if there has been none)
static void CheckQoS(const string &what, const map<string, int> &qos, const string &topic, int exp) {
	auto p = qos.find(topic);
	int q = (p != qos.end()) ? p->second : -1;
	if (q != exp) {
		TestFail("%s: QoS of [%s] is %d instead of %d", what.c_str(), topic.c_str(), q, exp);
	}
}

// retain flag of the last publication of the topic
static void CheckRetain(const string &what, const map<string, bool> &retain, const string &topic, bool exp) {
	auto p = retain.find(topic);
	if (p == retain.end()) {
		TestFail("%s: [%s] is not published", what.c_str(), topic.c_str());
	} else if (p->second != exp) {
		TestFail("%s: retain flag of [%s] is %d instead of %d", what.c_str(), topic.c_str(), p->second, exp);
	}
}

static void CheckSubscriptions(const string &what, const set<string> &subscr, const set<string> &exp) {
	string s, e;
	for (auto &t : subscr) {
		s.append(s.empty() ? "" : " ").append(t);
	}
	for (auto &t : exp) {
		e.append(e.empty() ? "" : " ").append(t);
	}
	syslog(LOG_INFO, "TEST: %s: subscriptions [%s]", what.c_str(), s.c_str());
	if (s != e) {
		TestFail("%s: subscriptions [%s] instead of [%s]", what.c_str(), s.c_str(), e.c_str());
	}
}

// a published device which is not working: its meta topics, the errors of all its controls by their access modes,
// and the subscriptions to the commands of its controls (a command makes the driver try to activate the device)
static void CheckInactivePublished(const string &what, const MQTTEmulator &mqtt, OWDeviceData *d) {
	if (d == NULL) {
		TestFail("%s: the device is not known to the driver", what.c_str());
		return;
	}
	CheckDeviceTopics(what, mqtt.m_lastPayload, d, false);
	set<string> exp;
	for (auto &cp : d->m_controls) {
		if (!cp.second.m_mqttListenTopic.empty()) {
			exp.insert(cp.second.m_mqttListenTopic);
		}
	}
	CheckSubscriptions(what + ", device [" + d->m_id + "]", SubscriptionsOf(mqtt, d->m_id + "/"), exp);
}

//
// Restoration of the mqtt state after reconnection (see OWFSDriver::RestoreMQTT()). The broker is restarted without
// persistence: both the subscriptions and the retained topics are lost. Both devices are working and polled already:
//  - publications fail without connection: the last value is not changed, so the changed value is published after
//    the reconnection in spite of changes_only;
//  - the reconnection event of Mainloop() restores the meta topics and the subscriptions of the working devices,
//    clears their error topics and polls them: all the values and the time stamp are published regardless of changes_only;
//  - published devices which are not working (the one deactivated without connection, the persistent one which has never
//    been found) get their meta topics, the errors of their controls and their subscriptions back, but no values;
//    the values are published by the first poll after reactivation regardless of changes_only;
//  - the stop of the driver removes all the topics of the published devices but the time stamps.
// The first connection of the driver triggers no restoration: the log of the other scenarios does not show it.
// The checks after the reconnection are done by the driver thread (see TestDriverOWNET).
//
static void CheckMqttReconnection(TestDriverOWNET &drv, MQTTEmulator &mqtt, OWDeviceData *d1, OWDeviceData *d2) {
	OWControlData &rwc = d2->m_controls.at("a-rw");
	OWControlData &txtc = d2->m_controls.at("c-txt");
	const string txtVal = txtc.m_lastVal; // the long text value polled before
	const set<string> subscr1 = { d1->m_controls.at("wo").m_mqttListenTopic, d1->m_controls.at("x-edge").m_mqttListenTopic };
	set<string> subscrAll = subscr1;
	subscrAll.insert(rwc.m_mqttListenTopic);
	subscrAll.insert(d2->m_controls.at("b-wo").m_mqttListenTopic);

	syslog(LOG_INFO, "TEST: mqtt reconnection with working devices");
	mqtt.Drop(true);
	WriteTestFile(rwc.m_owfsReadFName, "6");
	drv.PollDevice(d2, true);
	if (rwc.m_lastVal != "5") {
		TestFail("ownet poll without mqtt connection: the last value of [%s] is [%s] instead of the published one [5]",
				rwc.m_mqttPublishTopic.c_str(), rwc.m_lastVal.c_str());
	}
	// the regular poll scheduled by the rescan (100 msec after it) has to come before the reconnection event
	this_thread::sleep_for(milliseconds(150));
	mqtt.Restore();
	drv.RunTillRescan(-1, [&]() { // the rescan scheduled by the rescan of CheckOwnet()
		string what = "ownet mqtt reconnection with working devices";
		CheckSubscriptions(what, SubscriptionsOf(mqtt, "97."), subscrAll);
		CheckDeviceTopics(what, mqtt.m_lastPayload, d1, true);
		CheckDeviceTopics(what, mqtt.m_lastPayload, d2, true);
		CheckTopic(what, mqtt.m_lastPayload, rwc.m_mqttPublishTopic, "6");
		CheckTopic(what, mqtt.m_lastPayload, txtc.m_mqttPublishTopic, txtVal);
		if (TopicPayload(mqtt.m_lastPayload, d2->m_mqttTimeTopic) == "<none>") {
			TestFail("%s: time stamp [%s] is not published", what.c_str(), d2->m_mqttTimeTopic.c_str());
		}
		// the persistent device which has never been found is published as not working: it is restored too
		CheckInactivePublished(what, mqtt, drv.FindDevice("99.000000000001"));
	});

	// Mainloop() has deactivated the devices with the clean up of their topics: everything but the time stamp is removed,
	// nothing is published for a device which has not been published
	string stopWhat = "ownet stop of the driver";
	CheckDeviceRemoved(stopWhat, mqtt, d2->m_id, "controls/Time");
	CheckDeviceRemoved(stopWhat, mqtt, d1->m_id, "");
	CheckDeviceRemoved(stopWhat, mqtt, "99.000000000001", "");
	CheckDeviceUnpublished(stopWhat, mqtt, "99.000000000002");

	syslog(LOG_INFO, "TEST: mqtt reconnection with a device deactivated without connection");
	for (OWDeviceData *d : {d1, d2}) {
		drv.ActivateDevice(d);
		d->m_existance = OWDeviceData::DEV_WORKING;
	}
	// the poll scheduled by the activation has to come before the reconnection event too
	this_thread::sleep_for(milliseconds(150));
	mqtt.Drop(true);
	drv.DeactivateDevice(d2, "r", false);
	mqtt.Restore();
	drv.RunTillRescan(300, [&]() {
		string what = "ownet mqtt reconnection with a deactivated device";
		// the deactivated device keeps its subscriptions and gets the errors of its controls by their access modes
		CheckSubscriptions(what, SubscriptionsOf(mqtt, "97."), subscrAll);
		CheckDeviceTopics(what, mqtt.m_lastPayload, d1, true);
		CheckDeviceTopics(what, mqtt.m_lastPayload, d2, false);
		CheckTopic(what, mqtt.m_lastPayload, rwc.m_mqttErrorTopic, "rw");
		CheckTopic(what, mqtt.m_lastPayload, d2->m_controls.at("b-wo").m_mqttErrorTopic, "w");
		CheckTopic(what, mqtt.m_lastPayload, txtc.m_mqttErrorTopic, "r");
		CheckTopic(what, mqtt.m_lastPayload, rwc.m_mqttPublishTopic, "<none>");
		CheckTopic(what, mqtt.m_lastPayload, txtc.m_mqttPublishTopic, "<none>");

		what = "ownet poll of a device reactivated after mqtt reconnection";
		drv.ActivateDevice(d2);
		d2->m_existance = OWDeviceData::DEV_WORKING;
		drv.PollDevice(d2, true);
		CheckDeviceTopics(what, mqtt.m_lastPayload, d2, true);
		CheckTopic(what, mqtt.m_lastPayload, rwc.m_mqttPublishTopic, "6");
		CheckTopic(what, mqtt.m_lastPayload, txtc.m_mqttPublishTopic, txtVal);
	});
}

// state letter of a device: Absent, New, Working, Configuration error, Error, Disabled
static char DevState(const OWDeviceData *d) {
	return "ANWCED"[d->m_existance];
}

// "id:state" of the devices of the driver
static string DevStates(OWFSDriver &drv) {
	string states;
	for (auto &p : drv.m_devPool) {
		if (!states.empty()) {
			states += ' ';
		}
		states.append(p.first).append(":").append(1, DevState(p.second.get()));
	}
	return states;
}

// "id:state" of the devices of the OWNET driver for the given states of 97.0000000000c1 and 97.0000000000c2: the devices
// given by name in test.json which owserver does not list are known to the driver too - the persistent ones are absent,
// the ones which are not persistent stay new, the rest have configuration errors
#define OWNET_STATES(c1, c2) "97.0000000000c1:" c1 " 97.0000000000c2:" c2 " 97.0000000000d1:D 98.0000000000a1:A 98.0000000000b1:N" \
	" 99.000000000001:A 99.000000000002:N 99.000000000003:C 99.000000000004:C 99.000000000005:C 99.000000000006:C" \
	" 99.000000000007:C 99.000000000008:C 99.000000000009:C 99.00000000000a:C"

//
// the disabled device DevIdOWD stays disabled without controls: there is no mqtt topic or subscription of it,
// and its init_val is not written into its control file fname (which contains "0")
//
static void CheckDisabledDevice(OWFSDriver &drv, MQTTEmulator &mqtt, const string &fname, const char *what) {
	OWDeviceData *dd = drv.FindDevice(DevIdOWD);
	if (dd == NULL) {
		TestFail("%s: device [%s] is not known to the driver", what, DevIdOWD);
		return;
	}
	string v = ReadTestFile(fname);
	string mqttName = string("owfs-") + DevIdOWD + "/", topics;
	for (auto &p : mqtt.m_lastPayload) {
		if (p.first.find(mqttName) != string::npos) {
			topics.append(" ").append(p.first);
		}
	}
	for (auto &t : mqtt.m_subscribed) {
		if (t.find(mqttName) != string::npos) {
			topics.append(" ").append(t);
		}
	}
	syslog(LOG_INFO, "TEST: %s: device [%s] state %c, %zu controls, file [%s], mqtt topics [%s]",
			what, DevIdOWD, DevState(dd), dd->m_controls.size(), v.c_str(), topics.c_str());
	if ((DevState(dd) != 'D') || !dd->m_controls.empty() || (v != "0") || !topics.empty()) {
		TestFail("%s: device [%s] state %c, %zu controls, file [%s], mqtt topics [%s] instead of D, 0, [0], []",
				what, DevIdOWD, DevState(dd), dd->m_controls.size(), v.c_str(), topics.c_str());
	}
}

// number of the lines of the test log which contain "text" after the last line containing "marker" (-1 without the marker)
static int CountLogLines(const char *marker, const char *text) {
	ifstream f("owfstestout.log");
	string line;
	int n = -1;
	while (getline(f, line)) {
		if (line.find(marker) != string::npos) {
			n = 0;
		} else if ((n >= 0) && (line.find(text) != string::npos)) {
			++n;
		}
	}
	return n;
}

static void SendCommand(OWFSDriver &drv, const string &topic, const char *payload); // defined below

//
// A published device which stops working. The stops of CheckMqttReconnection() have removed the devices from mqtt,
// so a rescan activates and publishes them again first.
//  - a write error deactivates the device: every control gets the error of its access mode, the subscriptions are kept;
//  - a command to the device which is not working makes the driver verify it at once: while the verification fails,
//    the command is ignored and the errors stay; when it succeeds, the device is activated (init_val is written,
//    the errors are cleared) and the command is executed;
//  - a failure of the verification is logged as an error once: its repetitions by the next scans are logged
//    for debugging only (the log mask of the check hides them). That goes for the init value which can not be written
//    as well: the failed write attempts of the repetitions are not logged as errors either.
//
static void CheckInactiveDevice(TestDriverOWNET &drv, MQTTEmulator &mqtt, OWDeviceData *d2) {
	const OWControlData &rwc = d2->m_controls.at("a-rw"), &woc = d2->m_controls.at("b-wo"), &txtc = d2->m_controls.at("c-txt");
	const set<string> subscr2 = { rwc.m_mqttListenTopic, woc.m_mqttListenTopic };
	syslog(LOG_INFO, "TEST: ownet device which stops working");
	OwStubReset();
	drv.Rescan();
	string states = DevStates(drv);
	if (states != OWNET_STATES("W", "W")) {
		TestFail("ownet rescan after the stops of the driver: devices [%s] instead of [%s]", states.c_str(), OWNET_STATES("W", "W"));
	}
	CheckInactivePublished("ownet rescan after the stops of the driver", mqtt, drv.FindDevice("99.000000000001"));

	string what = "write error of a working device";
	OwStubReset();
	OwStub.failPath = "97.0000000000c2/b-wo";
	OwStub.failWrite = -1;
	SendCommand(drv, woc.m_mqttListenTopic, "9");
	CheckOwnetCalls(what, 1, 1, "97.0000000000c2/b-wo:1", "", "97.0000000000c2/b-wo:3");
	what = "ownet " + what;
	if (DevState(d2) != 'A') {
		TestFail("%s: device [%s] state %c instead of A", what.c_str(), d2->m_id.c_str(), DevState(d2));
	}
	CheckInactivePublished(what, mqtt, d2);
	CheckTopic(what, mqtt.m_lastPayload, rwc.m_mqttErrorTopic, "rw");
	CheckTopic(what, mqtt.m_lastPayload, woc.m_mqttErrorTopic, "w");
	CheckTopic(what, mqtt.m_lastPayload, txtc.m_mqttErrorTopic, "r");

	what = "command to a device which can not be verified";
	const string before = ReadTestFile(woc.m_owfsWriteFName);
	OwStubReset();
	OwStub.failPath = "97.0000000000c2/a-rw";
	OwStub.failPresent = -1;
	SendCommand(drv, woc.m_mqttListenTopic, "8");
	CheckOwnetCalls(what, 1, 1, "97.0000000000c2/a-rw:3", "", "");
	what = "ownet " + what;
	string v = ReadTestFile(woc.m_owfsWriteFName);
	if ((DevState(d2) != 'A') || (v != before)) {
		TestFail("%s: device [%s] state %c, [%s] contains [%s] instead of A, [%s]", what.c_str(), d2->m_id.c_str(), DevState(d2),
				woc.m_owfsWriteFName.c_str(), v.c_str(), before.c_str());
	}
	CheckInactivePublished(what, mqtt, d2);

	what = "command to a device which is available again";
	OwStubReset();
	SendCommand(drv, woc.m_mqttListenTopic, "7");
	CheckOwnetCalls(what, 1, 1, "97.0000000000c2/a-rw:2 97.0000000000c2/b-wo:1 97.0000000000c2/c-txt:1", "",
			"97.0000000000c2/a-rw:1 97.0000000000c2/b-wo:1");
	what = "ownet " + what;
	v = ReadTestFile(woc.m_owfsWriteFName);
	syslog(LOG_INFO, "TEST: %s: device [%s] state %c, [%s] contains [%s]", what.c_str(), d2->m_id.c_str(), DevState(d2), woc.m_owfsWriteFName.c_str(), v.c_str());
	if ((DevState(d2) != 'W') || (v != "7")) {
		TestFail("%s: device [%s] state %c, [%s] contains [%s] instead of W, [7]", what.c_str(), d2->m_id.c_str(), DevState(d2),
				woc.m_owfsWriteFName.c_str(), v.c_str());
	}
	CheckDeviceTopics(what, mqtt.m_lastPayload, d2, true);
	CheckSubscriptions(what, SubscriptionsOf(mqtt, d2->m_id + "/"), subscr2);

	what = "repeated failures of the verification";
	drv.DeactivateDevice(d2, "r", false);
	OwStubReset();
	OwStub.failPath = "97.0000000000c2/a-rw";
	OwStub.failPresent = -1;
	const char *marker = "TEST: ownet rescans of a device which can not be verified";
	int mask = app_setlogmask(LOG_UPTO(LOG_INFO)); // debug messages are not logged by these rescans
	syslog(LOG_INFO, "%s", marker);
	drv.Rescan();
	drv.Rescan();
	app_setlogmask(mask);
	int verifyErrs = CountLogLines(marker, "Unable to verify"), accessErrs = CountLogLines(marker, "access error");
	CheckOwnetCalls(what, 1, 1, "97.0000000000c2/a-rw:6", "", ""); // both rescans have checked the device
	syslog(LOG_INFO, "TEST: ownet %s: %d verification errors and %d access errors are logged by 2 rescans", what.c_str(), verifyErrs, accessErrs);
	if ((verifyErrs != 1) || (accessErrs != 3)) {
		TestFail("ownet %s: %d verification errors and %d access errors are logged by 2 rescans instead of 1, 3", what.c_str(), verifyErrs, accessErrs);
	}

	// the device works in between, so the failure of the init value write is a new one: it is logged as an error again
	what = "repeated failures of the init value write";
	OwStubReset();
	drv.Rescan();
	if (DevState(d2) != 'W') {
		TestFail("ownet %s: device [%s] state %c instead of W before the failures", what.c_str(), d2->m_id.c_str(), DevState(d2));
	}
	drv.DeactivateDevice(d2, "r", false);
	OwStubReset();
	OwStub.failPath = "97.0000000000c2/a-rw";
	OwStub.failWrite = -1;
	marker = "TEST: ownet rescans of a device whose init value can not be written";
	mask = app_setlogmask(LOG_UPTO(LOG_INFO)); // debug messages are not logged by these rescans
	syslog(LOG_INFO, "%s", marker);
	drv.Rescan();
	drv.Rescan();
	app_setlogmask(mask);
	verifyErrs = CountLogLines(marker, "Unable to verify");
	int initErrs = CountLogLines(marker, "write init error"), writeErrs = CountLogLines(marker, "write error");
	// every rescan: the checks of read and write access, "retries" write attempts and the access check of WriteControl()
	CheckOwnetCalls(what, 1, 1, "97.0000000000c2/a-rw:6", "", "97.0000000000c2/a-rw:6");
	syslog(LOG_INFO, "TEST: ownet %s: %d verification errors, %d init errors and %d failed write attempts are logged by 2 rescans",
			what.c_str(), verifyErrs, initErrs, writeErrs);
	if ((verifyErrs != 1) || (initErrs != 1) || (writeErrs != 3)) {
		TestFail("ownet %s: %d verification errors, %d init errors and %d failed write attempts are logged by 2 rescans instead of 1, 1, 3",
				what.c_str(), verifyErrs, initErrs, writeErrs);
	}
	OwStubReset();
}

//
// The OWNET driver works through the common code of OWFSDriver:
//  - VerifyControls() checks every control on its own: nothing is carried over from the previous control or attempt,
//    a path is checked up to the 1st success, the init value is written by WriteControl()
//  - ReadControl() and WriteControl() make "retries" attempts (at least one); when all of them have failed,
//    one access check tells a disappeared control (-1) from a read or write error (-2)
//  - Rescan() processes the entries listed by owserver: devices are verified with init and activated,
//    other entries are skipped; a disabled device is not accessed at all, has no mqtt topics and is not deactivated
//    by the stop of the driver
//  - PollDevice() reads a text value longer than the former 31-byte read buffer whole; a value longer than
//    the read buffer is truncated (with a warning) and published up to MAX_TEXT_TXT_LEN chars
//  - mqtt_qos of a device is the QoS of its controls which do not have their own one, the topics of the device get
//    the highest QoS of its controls; mqtt_retain of a device is the retain flag of the values of such controls,
//    other topics are always retained
//  - the persistent devices given by name which owserver does not list are published as not working without any access
//    to owserver; the other devices given by name are just known to the driver
//  - the mqtt state of the devices is restored after mqtt reconnection (see CheckMqttReconnection())
//  - a device which stops working stays published with the errors of its controls and its subscriptions; a command makes
//    the driver try to activate it (see CheckInactiveDevice())
// The files of the devices are removed afterwards: the rescan scenario must not find them.
//
void CheckOwnet(DrvConfig &cfg) {
	OwStub.base = cfg.GetBasePath() + "/";
	OWNET_init_p = OwStubInit;
	OWNET_dirprocess_p = OwStubDirprocess;
	OWNET_present_p = OwStubPresent;
	OWNET_lread_p = OwStubLread;
	OWNET_lwrite_p = OwStubLwrite;
	OWNET_close_p = OwStubClose;
	OWNET_finish_p = OwStubFinish;

	MQTTEmulator mqttDummy("", 1234, 10);
	TestDriverOWNET drv(cfg, mqttDummy);
	OWDeviceData *d1 = NULL, *d2 = NULL;
	if ((mqttDummy.Connect(&drv) < 0) || (drv.Init() < 0) || (drv.AddDevice(DevIdOW1, &d1) != OWFSDriver::DEV_ADDED)
			|| (drv.AddDevice(DevIdOW2, &d2) != OWFSDriver::DEV_ADDED)) {
		TestFail("ownet driver or its test devices are not configured");
		return;
	}
	const string &wo = d1->m_controls.at("wo").m_owfsWriteFName;
	const string &rw = d2->m_controls.at("a-rw").m_owfsWriteFName;
	const string &wo2 = d2->m_controls.at("b-wo").m_owfsWriteFName;
	const string &txt = d2->m_controls.at("c-txt").m_owfsReadFName;
	WriteTestFile(wo, "");
	WriteTestFile(d1->m_controls.at("x-edge").m_owfsWriteFName, "");
	WriteTestFile(rw, "0");
	WriteTestFile(wo2, "");
	WriteTestFile(txt, "text");

	// write-only control without init_val first; init_val of a separate switched control is not written
	CheckOwnetCase(drv, d1, true, "[97.0000000000c1] write-only controls", 1,
			"97.0000000000c1/wo:1 97.0000000000c1/x-sw:1", "");
	// a missing path is checked "retries" times
	RemoveTestFile(wo);
	CheckOwnetCase(drv, d1, true, "[97.0000000000c1] without control file", -1,
			"97.0000000000c1/wo:3", "");
	WriteTestFile(wo, "");
	// at least one attempt is made whatever the retries are
	int retries = d1->m_retries;
	d1->m_retries = 0;
	CheckOwnetCase(drv, d1, true, "[97.0000000000c1] with retries 0", 1,
			"97.0000000000c1/wo:1 97.0000000000c1/x-sw:1", "");
	d1->m_retries = retries;

	// write-only control after a control with init_val is checked once
	CheckOwnetCase(drv, d2, true, "[97.0000000000c2] init and write-only", 1,
			"97.0000000000c2/a-rw:2 97.0000000000c2/b-wo:1 97.0000000000c2/c-txt:1", "97.0000000000c2/a-rw:1");
	string v = ReadTestFile(rw);
	if (v != "5") {
		TestFail("ownet verify [97.0000000000c2]: [%s] contains [%s] instead of init_val [5]", rw.c_str(), v.c_str());
	}
	// a failed attempt does not affect the next successful one
	OwStub.failPath = "97.0000000000c2/b-wo";
	OwStub.failPresent = 1;
	CheckOwnetCase(drv, d2, true, "[97.0000000000c2] with one exchange failure", 1,
			"97.0000000000c2/a-rw:2 97.0000000000c2/b-wo:2 97.0000000000c2/c-txt:1", "97.0000000000c2/a-rw:1");
	// failed init write: "retries" write attempts, then one access check of WriteControl()
	OwStub.failPath = "97.0000000000c2/a-rw";
	OwStub.failWrite = -1;
	CheckOwnetCase(drv, d2, true, "[97.0000000000c2] with init write failures", -1,
			"97.0000000000c2/a-rw:3", "97.0000000000c2/a-rw:3");
	// verification without init: every path once, no writes
	CheckOwnetCase(drv, d2, false, "[97.0000000000c2] without init", 1,
			"97.0000000000c2/a-rw:2 97.0000000000c2/b-wo:1 97.0000000000c2/c-txt:1", "");

	// read: the 1st successful attempt gives the data, no access check
	CheckOwnetRead(drv, rw, 3, "[97.0000000000c2/a-rw]", 1, "5", "", "97.0000000000c2/a-rw:1");
	OwStub.failPath = "97.0000000000c2/a-rw";
	OwStub.failRead = 2;
	CheckOwnetRead(drv, rw, 3, "[97.0000000000c2/a-rw] after 2 failures", 1, "5", "", "97.0000000000c2/a-rw:3");
	// read error: "retries" attempts, the control is accessible
	OwStub.failPath = "97.0000000000c2/a-rw";
	OwStub.failRead = -1;
	CheckOwnetRead(drv, rw, 3, "[97.0000000000c2/a-rw] with read failures", -2, "",
			"97.0000000000c2/a-rw:1", "97.0000000000c2/a-rw:3");
	OwStub.failPath = "97.0000000000c2/a-rw";
	OwStub.failRead = -1;
	CheckOwnetRead(drv, rw, 0, "[97.0000000000c2/a-rw] with retries 0", -2, "",
			"97.0000000000c2/a-rw:1", "97.0000000000c2/a-rw:1");
	// disappeared control: "retries" attempts, the control is not accessible
	RemoveTestFile(rw);
	CheckOwnetRead(drv, rw, 3, "[97.0000000000c2/a-rw] without control file", -1, "",
			"97.0000000000c2/a-rw:1", "97.0000000000c2/a-rw:3");
	WriteTestFile(rw, "0");

	// write: the 1st successful attempt finishes the write, no access check
	CheckOwnetWrite(drv, wo2, "12", 3, "[97.0000000000c2/b-wo]", 1, "", "97.0000000000c2/b-wo:1");
	v = ReadTestFile(wo2);
	if (v != "12") {
		TestFail("ownet write [97.0000000000c2/b-wo]: [%s] contains [%s] instead of [12]", wo2.c_str(), v.c_str());
	}
	OwStub.failPath = "97.0000000000c2/b-wo";
	OwStub.failWrite = 2;
	CheckOwnetWrite(drv, wo2, "3", 3, "[97.0000000000c2/b-wo] after 2 failures", 1, "", "97.0000000000c2/b-wo:3");
	// write error: "retries" attempts, the control is accessible
	OwStub.failPath = "97.0000000000c2/b-wo";
	OwStub.failWrite = -1;
	CheckOwnetWrite(drv, wo2, "4", 3, "[97.0000000000c2/b-wo] with write failures", -2,
			"97.0000000000c2/b-wo:1", "97.0000000000c2/b-wo:3");
	OwStub.failPath = "97.0000000000c2/b-wo";
	OwStub.failWrite = -1;
	CheckOwnetWrite(drv, wo2, "4", 0, "[97.0000000000c2/b-wo] with retries 0", -2,
			"97.0000000000c2/b-wo:1", "97.0000000000c2/b-wo:1");
	// disappeared control: "retries" attempts, the control is not accessible
	RemoveTestFile(wo2);
	CheckOwnetWrite(drv, wo2, "4", 3, "[97.0000000000c2/b-wo] without control file", -1,
			"97.0000000000c2/b-wo:1", "97.0000000000c2/b-wo:3");
	WriteTestFile(wo2, "");

	// rescan: both new devices are found among other entries of owserver, verified with init and activated;
	// the disabled device is found too, but there is no access to it (its init_val is not written either).
	// The other devices given by name in test.json are not found: owserver is not asked about them (see the calls),
	// but the driver knows them since this scan - the ones with configuration errors too
	const string dirD = cfg.GetBasePath() + "/" + DevIdOWD, rwD = dirD + "/a-rw";
	WriteTestFile(rwD, "0");
	OwStubReset();
	int rc = drv.Rescan();
	if (OwStub.dirprocess != 1) {
		TestFail("ownet rescan: %d dirprocess calls instead of 1", OwStub.dirprocess);
	}
	CheckOwnetCalls("rescan", rc, 1,
			"97.0000000000c1/wo:1 97.0000000000c1/x-sw:1 97.0000000000c2/a-rw:2 97.0000000000c2/b-wo:1 97.0000000000c2/c-txt:1", "",
			"97.0000000000c2/a-rw:1");
	const char *expStates = OWNET_STATES("W", "W");
	string states = DevStates(drv);
	syslog(LOG_INFO, "TEST: ownet devices after rescan [%s]", states.c_str());
	if (states != expStates) {
		TestFail("ownet devices after rescan [%s] instead of [%s]", states.c_str(), expStates);
	}
	// the persistent devices which are not found are published as not working, the ones which are not persistent
	// (they stay new) or have configuration errors are not published
	{
		string what = "ownet devices which are not found by the rescan";
		syslog(LOG_INFO, "TEST: %s", what.c_str());
		CheckInactivePublished(what, mqttDummy, drv.FindDevice("99.000000000001"));
		CheckInactivePublished(what, mqttDummy, drv.FindDevice("98.0000000000a1"));
		CheckDeviceUnpublished(what, mqttDummy, "99.000000000002");
		CheckDeviceUnpublished(what, mqttDummy, "98.0000000000b1");
		CheckDeviceUnpublished(what, mqttDummy, "99.000000000003");
	}
	v = ReadTestFile(rw);
	if (v != "5") {
		TestFail("ownet rescan: [%s] contains [%s] instead of init_val [5]", rw.c_str(), v.c_str());
	}
	CheckDisabledDevice(drv, mqttDummy, rwD, "rescan");
	// the next scans skip the disabled device at once
	OwStubReset();
	drv.ProcessDirEntry((cfg.GetBasePath() + "/" + DevIdOWD).c_str());
	CheckOwnetCalls("disabled device found again", 1, 1, "", "", "");
	CheckDisabledDevice(drv, mqttDummy, rwD, "disabled device found again");

	// poll of the working device: the text value is published whole up to MAX_TEXT_TXT_LEN chars
	const string &txtTopic = d2->m_controls.at("c-txt").m_mqttPublishTopic;
	static const struct { size_t len, expLen; } txtCases[] = {
		{ 100, 100 },             // longer than the former read buffer
		{ 300, MAX_TEXT_TXT_LEN } // longer than the read buffer: truncated by the read and by the text format
	};
	for (auto &c : txtCases) {
		string val = PatternText(c.len);
		WriteTestFile(txt, val.c_str());
		mqttDummy.m_lastPayload.erase(txtTopic);
		drv.PollDevice(d2, true);
		auto p = mqttDummy.m_lastPayload.find(txtTopic);
		string pub = (p != mqttDummy.m_lastPayload.end()) ? p->second : string("<none>");
		syslog(LOG_INFO, "TEST: ownet poll of %zu-char text value: [%s] published (%zu chars)", c.len, pub.c_str(), pub.length());
		if (pub != val.substr(0, c.expLen)) {
			TestFail("ownet poll of %zu-char text value: [%s] published instead of its first %zu chars", c.len, pub.c_str(), c.expLen);
		}
	}

	// QoS of the topics published and subscribed by the activation and the polls: mqtt_qos 1 of device 97.0000000000c2
	// applies to its controls except c-txt with mqtt_qos 0, its own topics get 1; device 97.0000000000c1 has QoS 0
	{
		string what = "ownet QoS of the topics";
		syslog(LOG_INFO, "TEST: %s", what.c_str());
		const OWControlData &rwc = d2->m_controls.at("a-rw"), &txtc = d2->m_controls.at("c-txt");
		CheckQoS(what, mqttDummy.m_lastQoS, rwc.m_mqttPublishTopic, 1);
		CheckQoS(what, mqttDummy.m_lastQoS, rwc.m_mqttErrorTopic, 1);
		CheckQoS(what, mqttDummy.m_subscrQoS, rwc.m_mqttListenTopic, 1);
		CheckQoS(what, mqttDummy.m_subscrQoS, d2->m_controls.at("b-wo").m_mqttListenTopic, 1);
		CheckQoS(what, mqttDummy.m_lastQoS, txtc.m_mqttPublishTopic, 0);
		CheckQoS(what, mqttDummy.m_lastQoS, txtc.m_mqttErrorTopic, 0);
		for (auto &mp : d2->m_mqttParams) {
			CheckQoS(what, mqttDummy.m_lastQoS, mp.first, 1);
		}
		CheckQoS(what, mqttDummy.m_lastQoS, d2->m_mqttTimeTopic, 1);
		for (auto &mp : d1->m_mqttParams) {
			CheckQoS(what, mqttDummy.m_lastQoS, mp.first, 0);
		}
		CheckQoS(what, mqttDummy.m_subscrQoS, d1->m_controls.at("wo").m_mqttListenTopic, 0);

		// mqtt_retain 0 of device 97.0000000000c2 applies to the values of its controls except c-txt with mqtt_retain 1;
		// meta topics, error topics and the time stamp are always retained
		what = "ownet retain flags of the topics";
		syslog(LOG_INFO, "TEST: %s", what.c_str());
		CheckRetain(what, mqttDummy.m_lastRetain, rwc.m_mqttPublishTopic, false);
		CheckRetain(what, mqttDummy.m_lastRetain, txtc.m_mqttPublishTopic, true);
		CheckRetain(what, mqttDummy.m_lastRetain, rwc.m_mqttErrorTopic, true);
		CheckRetain(what, mqttDummy.m_lastRetain, txtc.m_mqttErrorTopic, true);
		for (auto &mp : d2->m_mqttParams) {
			CheckRetain(what, mqttDummy.m_lastRetain, mp.first, true);
		}
		CheckRetain(what, mqttDummy.m_lastRetain, d2->m_mqttTimeTopic, true);

		// mqtt_max (a real number) and mqtt_min (a string) of a-rw are published as text
		what = "ownet limits of a control";
		CheckTopic(what, mqttDummy.m_lastPayload, rwc.m_mqttPublishTopic + "/meta/max", "99.5");
		CheckTopic(what, mqttDummy.m_lastPayload, rwc.m_mqttPublishTopic + "/meta/min", "-0.25");
	}

	CheckMqttReconnection(drv, mqttDummy, d1, d2);
	CheckInactiveDevice(drv, mqttDummy, d2);
	// neither Mainloop() of the reconnection checks (at its stops) nor the rescans do anything with the disabled device
	CheckDisabledDevice(drv, mqttDummy, rwD, "disabled device after stops of the driver");
	RemoveTestFile(rwD);
	RemoveTestDir(dirD);

	RemoveDeviceControls(d1);
	RemoveDeviceDir(d1);
	RemoveDeviceControls(d2);
	RemoveDeviceDir(d2);
}


//
// Credentials of the mqtt connection ("mqtt_username", "mqtt_password"): strings, empty by default; a password needs
// a user name. The password is never logged: the dump of the configuration hides it. The configuration files of the check
// are written without logging of their contents (unlike WriteTestFile() does it), so the log of the check has to be free
// of the password.
//
void CheckMqttCredentials(const string &basePath) {
	const char *marker = "TEST: mqtt credentials";
	const string secret = "s3cr3t-Pa55w0rd";
	syslog(LOG_INFO, "%s", marker);
	auto load = [&](DrvConfig &cfg, const string &params) {
		string fname = basePath + "/cfg_credentials.json";
		{
			ofstream f(fname.c_str(), ios::binary);
			f << "{ " << params << "\"devices\": [ { \"id\": \".*\" } ] }";
		}
		int rc = cfg.Load(fname);
		unlink(fname.c_str());
		return rc;
	};
	const struct { const char *what; string params; string user, password; } accepted[] = {
		{ "no credentials", "", "", "" },
		{ "a user name without a password", "\"mqtt_username\": \"gw\", ", "gw", "" },
		{ "a user name and an empty password", "\"mqtt_username\": \"gw\", \"mqtt_password\": \"\", ", "gw", "" },
		{ "a user name and a password", "\"mqtt_username\": \"gw\", \"mqtt_password\": \"" + secret + "\", ", "gw", secret }
	};
	for (auto &a : accepted) {
		DrvConfig cfg;
		if (load(cfg, a.params) < 0) {
			TestFail("config with %s is not loaded", a.what);
			continue;
		}
		const char *pw = cfg.GetMQTTPassword().empty() ? "empty" : ((cfg.GetMQTTPassword() == a.password) ? "the given one" : "a wrong one");
		syslog(LOG_INFO, "TEST: config with %s: user name [%s], password is %s", a.what, cfg.GetMQTTUsername().c_str(), pw);
		if ((cfg.GetMQTTUsername() != a.user) || (cfg.GetMQTTPassword() != a.password)) {
			TestFail("config with %s: user name [%s] instead of [%s], password is %s", a.what, cfg.GetMQTTUsername().c_str(), a.user.c_str(), pw);
		}
	}
	const struct { const char *what; string params; } rejected[] = {
		{ "a password without a user name", "\"mqtt_password\": \"" + secret + "\", " },
		{ "a user name which is not a string", "\"mqtt_username\": 5, " },
		{ "a password which is not a string", "\"mqtt_username\": \"gw\", \"mqtt_password\": 12345, " }
	};
	for (auto &r : rejected) {
		DrvConfig cfg;
		if (load(cfg, r.params) >= 0) {
			TestFail("config with %s is accepted", r.what);
		} else {
			syslog(LOG_INFO, "TEST: config with %s is rejected", r.what);
		}
	}
	int logged = CountLogLines(marker, secret.c_str());
	if (logged != 0) {
		TestFail("the mqtt password is logged %d time(s)", logged);
	}
}

//
// Client id of the mqtt connection ("mqtt_cli_id"): a string. Without it (or with an empty one) the id depends on the number
// of the configuration among the ones of the process, so that the clients of several configurations do not drop each other
// at the same broker: "owfs" for the first configuration, "owfs2", "owfs3" etc. for the next ones. A given id is used
// as it is whatever the number of the configuration is.
//
void CheckMqttClientId(const string &basePath) {
	syslog(LOG_INFO, "TEST: mqtt client id");
	// instance 0: Load() is called without the number of the configuration
	static const struct { const char *what; const char *params; int instance; const char *id; } cases[] = {
		{ "no mqtt_cli_id, the number of the configuration is not given", "", 0, "owfs" },
		{ "no mqtt_cli_id, configuration 1", "", 1, "owfs" },
		{ "no mqtt_cli_id, configuration 2", "", 2, "owfs2" },
		{ "no mqtt_cli_id, configuration 3", "", 3, "owfs3" },
		{ "no mqtt_cli_id, configuration 12", "", 12, "owfs12" },
		{ "an empty mqtt_cli_id, configuration 1", "\"mqtt_cli_id\": \"\", ", 1, "owfs" },
		{ "an empty mqtt_cli_id, configuration 2", "\"mqtt_cli_id\": \"\", ", 2, "owfs2" },
		{ "mqtt_cli_id [gw], configuration 1", "\"mqtt_cli_id\": \"gw\", ", 1, "gw" },
		{ "mqtt_cli_id [gw], configuration 2", "\"mqtt_cli_id\": \"gw\", ", 2, "gw" },
		{ "mqtt_cli_id [owfs], configuration 3", "\"mqtt_cli_id\": \"owfs\", ", 3, "owfs" }
	};
	const string fname = basePath + "/cfg_check.json";
	for (auto &c : cases) {
		DrvConfig cfg;
		WriteTestFile(fname, (string("{ ") + c.params + "\"devices\": [ { \"id\": \".*\" } ] }").c_str());
		int rc = (c.instance == 0) ? cfg.Load(fname) : cfg.Load(fname, c.instance);
		RemoveTestFile(fname);
		if (rc < 0) {
			TestFail("config with %s is not loaded", c.what);
			continue;
		}
		syslog(LOG_INFO, "TEST: config with %s: mqtt client id [%s]", c.what, cfg.GetMQTTCliId().c_str());
		if (cfg.GetMQTTCliId() != c.id) {
			TestFail("config with %s: mqtt client id [%s] instead of [%s]", c.what, cfg.GetMQTTCliId().c_str(), c.id);
		}
	}
	CheckConfigTextRejected(basePath, "mqtt_cli_id which is not a string", "{ \"mqtt_cli_id\": 5, \"devices\": [ { \"id\": \".*\" } ] }");
}

// files and directories under dir (recursively, sorted by name): "name/" for a directory, "name=[content]" for a file
static void ListTestTree(const string &dir, const string &rel, string &out) {
	DIR *d = opendir(dir.c_str());
	if (d == NULL) {
		return;
	}
	set<string> names;
	struct dirent *ent;
	while ((ent = readdir(d)) != NULL) {
		string n = ent->d_name;
		if ((n != ".") && (n != "..")) {
			names.insert(n);
		}
	}
	closedir(d);
	for (auto &n : names) {
		string path = dir + "/" + n;
		struct stat st;
		if (stat(path.c_str(), &st) < 0) {
			continue;
		}
		out.append(out.empty() ? "" : " ").append(rel).append(n);
		if (S_ISDIR(st.st_mode)) {
			out.append("/");
			ListTestTree(path, rel + n + "/", out);
		} else {
			out.append("=[").append(ReadTestFile(path)).append("]");
		}
	}
}

static string TestTree(const string &dir) {
	string out;
	ListTestTree(dir, "", out);
	return out;
}

// remove a file or a directory with all its contents
static void RemoveTestTree(const string &path) {
	struct stat st;
	if (lstat(path.c_str(), &st) < 0) {
		return;
	}
	if (S_ISDIR(st.st_mode)) {
		DIR *d = opendir(path.c_str());
		if (d != NULL) {
			set<string> names;
			struct dirent *ent;
			while ((ent = readdir(d)) != NULL) {
				string n = ent->d_name;
				if ((n != ".") && (n != "..")) {
					names.insert(n);
				}
			}
			closedir(d);
			for (auto &n : names) {
				RemoveTestTree(path + "/" + n);
			}
		}
		RemoveTestDir(path);
	} else {
		RemoveTestFile(path);
	}
}

// process an mqtt message by the driver the way Mainloop() does it
static void SendCommand(OWFSDriver &drv, const string &topic, const char *payload) {
	struct mosquitto_message m;
	memset(&m, 0, sizeof(m));
	m.topic = (char*)topic.c_str();
	m.payload = (void*)payload;
	m.payloadlen = (int)strlen(payload);
	EvtMqtt evt(&m); // owned NUL-terminated copy, as in the event queue
	syslog(LOG_INFO, "TEST: command [%s] to [%s]", payload, topic.c_str());
	drv.ProcessMessage(evt.GetMQTT());
}

// configuration of the "create_path" checks: devices 96.* in base path "base"
static string CreatePathConfigText(const string &base, const char *createPath, const char *other = "") {
	return string("{ \"base_path\": \"") + base + "\", " + ((createPath != NULL) ? string("\"create_path\": ") + createPath + ", " : string()) + other
		+ "\"devices\": ["
		" { \"id\": \"96[.].*\", \"persist\": 1, \"retries\": 2, \"time_stamp\": 0 },"                       // a pattern: not a device
		" { \"id\": \"96.0000000000e1\", \"descr\": \"wo\", \"controls\": [ { \"name\": \"out\", \"data_type\": \"int\", \"read\": 0, \"write\": 1 } ] },"
		" { \"id\": \"96.0000000000e2\", \"descr\": \"rw\", \"controls\": [ { \"name\": \"rw\", \"data_type\": \"int\", \"read\": 1, \"write\": 1 } ] },"
		" { \"id\": \"96.0000000000e3\", \"descr\": \"ro\", \"controls\": [ { \"name\": \"ro\", \"data_type\": \"int\", \"read\": 1, \"write\": 0 } ] },"
		" { \"id\": \"96.0000000000e4\", \"descr\": \"disabled\", \"disabled\": 1,"
			" \"controls\": [ { \"name\": \"out\", \"data_type\": \"int\", \"read\": 0, \"write\": 1 } ] },"
		" { \"id\": \"96.0000000000e5\", \"descr\": \"init\","
			" \"controls\": [ { \"name\": \"out\", \"data_type\": \"int\", \"read\": 0, \"write\": 1, \"init_val\": \"5\" } ] },"
		" { \"id\": \"96.0000000000e6\", \"descr\": \"edge\","
			" \"controls\": [ { \"name\": \"sw\", \"data_type\": \"int\", \"read\": 1, \"write\": \"edge,sw-out\" } ] },"
		" { \"id\": \"notmatching\", \"controls\": [ { \"name\": \"out\", \"read\": 0, \"write\": 1 } ] }"    // a name which does not match scan_mask
		" ] }";
}

// states of the devices of the driver and the files in its base path
static void CheckCreateState(OWFSDriver &drv, const string &base, const char *what, const char *expStates, const char *expTree) {
	string states = DevStates(drv), tree = TestTree(base);
	syslog(LOG_INFO, "TEST: create_path %s: devices [%s], files [%s]", what, states.c_str(), tree.c_str());
	if ((states != expStates) || (tree != expTree)) {
		TestFail("create_path %s: devices [%s], files [%s] instead of [%s], [%s]", what, states.c_str(), tree.c_str(), expStates, expTree);
	}
}

//
// "create_path" of the configuration itself: 0 or 1, ignored with owfs_server; the devices given by name (in the order
// of the configuration) are those whose ids have no regular expression syntax but '.'
//
static void CheckCreatePathConfig(const string &basePath, DrvConfig &cfg) {
	string ids;
	for (auto &id : cfg.GetExplicitDevices()) {
		ids.append(ids.empty() ? "" : " ").append(id);
	}
	const char *expIds = "96.0000000000e1 96.0000000000e2 96.0000000000e3 96.0000000000e4 96.0000000000e5 96.0000000000e6 notmatching";
	syslog(LOG_INFO, "TEST: create_path %d, devices given by name [%s]", cfg.IsCreatePath(), ids.c_str());
	if (!cfg.IsCreatePath() || (ids != expIds)) {
		TestFail("create_path %d, devices given by name [%s] instead of 1, [%s]", cfg.IsCreatePath(), ids.c_str(), expIds);
	}
	DrvConfig cfgOw, cfgDef;
	if ((LoadConfigText(cfgOw, basePath, CreatePathConfigText(basePath + "/cp", "1", "\"owfs_server\": \"localhost:4304\", ")) < 0) || cfgOw.IsCreatePath()) {
		TestFail("create_path with owfs_server is not loaded or is not ignored");
	}
	if ((LoadConfigText(cfgDef, basePath, CreatePathConfigText(basePath + "/cp", NULL)) < 0) || cfgDef.IsCreatePath()) {
		TestFail("config without create_path is not loaded or creates paths");
	}
	CheckConfigTextRejected(basePath, "create_path 2", CreatePathConfigText(basePath + "/cp", "2"));
	CheckConfigTextRejected(basePath, "create_path [1]", CreatePathConfigText(basePath + "/cp", "\"1\""));
}

//
// FS driver with "create_path" 1 (see OWFSDriverFS):
//  - Init() creates base path which does not exist and fails if it can not be created; without "create_path" nothing is created;
//  - the devices given by name in the configuration are processed by every scan even without their directories: the check
//    of write access creates the file of a control with the directory of the device; a disabled device, a pattern and a name
//    which does not match scan_mask create nothing; the file of a read-only control is never created, so its device stays absent
//    (being persistent, it is published as not working);
//  - write access goes first: the file of a read/write control is created and can be read then; init_val is written into it;
//  - an empty file has no value yet: nothing is published and the device keeps working; an edge control without a value
//    executes the command;
//  - a write creates a missing file (and the directory) again; if it can be neither opened nor created, the device is
//    deactivated: it stays published with the errors of its controls, neither a scan nor a command can activate it; after
//    the obstacle is removed a command activates it at once and is executed;
//  - a directory which can not be created is logged as an error by the scan which meets the failure first: its repetitions
//    by the next scans are logged for debugging only, like the other failures of the verification of a device;
//  - a control which can not be read deactivates its device; the scan creates the file of a read/write control again;
//  - without "create_path" the driver creates nothing, and an empty file is a read error as before.
// The files are removed afterwards.
//
void CheckCreatePath(const string &basePath) {
	const string base = basePath + "/cp", blocker = basePath + "/cp-file", baseOff = basePath + "/cp-off";
	const string topics = "/devices/owfs-";
	const char *e1 = "96.0000000000e1", *e2 = "96.0000000000e2", *e3 = "96.0000000000e3", *e6 = "96.0000000000e6";
	MQTTEmulator mqtt("", 1234, 10);
	syslog(LOG_INFO, "TEST: create_path");

	// base path under a regular file can not be created: the driver does not start
	WriteTestFile(blocker, "x");
	{
		DrvConfig cfgBad;
		if (LoadConfigText(cfgBad, basePath, CreatePathConfigText(blocker + "/sub", "1")) < 0) {
			TestFail("create_path: config with base path under a file is not loaded");
		} else {
			OWFSDriverFS drvBad(cfgBad, mqtt);
			int rc = drvBad.Init();
			syslog(LOG_INFO, "TEST: create_path init with base path under a file: rc %d", rc);
			if (rc >= 0) {
				TestFail("create_path: init with base path under a file: rc %d instead of -1", rc);
			}
		}
	}
	// without create_path nothing is created: neither base path by Init() nor the devices by the scan
	{
		DrvConfig cfgOff;
		if (LoadConfigText(cfgOff, basePath, CreatePathConfigText(baseOff, "0")) < 0) {
			TestFail("create_path: config with create_path 0 is not loaded");
		} else {
			OWFSDriverFS drvOff(cfgOff, mqtt);
			int rc = (mqtt.Connect(&drvOff) < 0) ? -9 : drvOff.Init();
			drvOff.Rescan();
			struct stat st;
			bool exists = (stat(baseOff.c_str(), &st) == 0);
			syslog(LOG_INFO, "TEST: create_path 0: init rc %d, base path exists %d, devices [%s]", rc, exists, DevStates(drvOff).c_str());
			if ((rc != 1) || exists || !drvOff.m_devPool.empty()) {
				TestFail("create_path 0: init rc %d, base path exists %d, devices [%s] instead of 1, 0, []", rc, exists, DevStates(drvOff).c_str());
			}
		}
	}

	DrvConfig cfg;
	if (LoadConfigText(cfg, basePath, CreatePathConfigText(base, "1")) < 0) {
		TestFail("create_path: config is not loaded");
		RemoveTestFile(blocker);
		return;
	}
	CheckCreatePathConfig(basePath, cfg);
	OWFSDriverFS drv(cfg, mqtt);
	int rc = (mqtt.Connect(&drv) < 0) ? -9 : drv.Init();
	struct stat st;
	bool exists = (stat(base.c_str(), &st) == 0) && S_ISDIR(st.st_mode);
	syslog(LOG_INFO, "TEST: create_path init: rc %d, base path exists %d", rc, exists);
	if ((rc != 1) || !exists) {
		TestFail("create_path init: rc %d, base path exists %d instead of 1, 1", rc, exists);
		mkpath(base.c_str(), S_IFDIR|S_IRWXU); // the other checks go on with base path created here
	}

	// the first scan: only the directory of the edge device exists, with its (empty) file to read
	WriteTestFile(base + "/" + e6 + "/sw", "");
	drv.Rescan();
	CheckCreateState(drv, base, "the first scan",
			"96.0000000000e1:W 96.0000000000e2:W 96.0000000000e3:A 96.0000000000e4:D 96.0000000000e5:W 96.0000000000e6:W",
			"96.0000000000e1/ 96.0000000000e1/out=[] 96.0000000000e2/ 96.0000000000e2/rw=[] 96.0000000000e5/ 96.0000000000e5/out=[5]"
			" 96.0000000000e6/ 96.0000000000e6/sw=[] 96.0000000000e6/sw-out=[]");
	OWDeviceData *d1 = drv.FindDevice(e1), *d2 = drv.FindDevice(e2), *d3 = drv.FindDevice(e3), *d6 = drv.FindDevice(e6);
	if ((d1 == NULL) || (d2 == NULL) || (d3 == NULL) || (d6 == NULL)) {
		TestFail("create_path: the devices are not found by the first scan");
		RemoveTestFile(blocker);
		RemoveTestTree(base);
		return;
	}
	string what = "create_path the first scan";
	const string outOn = topics + e1 + "/controls/out/on", rwTopic = topics + e2 + "/controls/rw", roTopic = topics + e3 + "/controls/ro";
	CheckTopic(what, mqtt.m_lastPayload, topics + e1 + "/meta/name", "wo");
	// the persistent device which can not be verified (no file to read) is published as not working, the disabled one is not
	CheckInactivePublished(what, mqtt, d3);
	CheckTopic(what, mqtt.m_lastPayload, topics + e3 + "/meta/name", "ro");
	CheckTopic(what, mqtt.m_lastPayload, roTopic + "/meta/error", "r");
	CheckDeviceUnpublished(what, mqtt, "96.0000000000e4");
	CheckSubscriptions(what, mqtt.m_subscribed, { outOn, rwTopic + "/on", topics + "96.0000000000e5/controls/out/on", topics + e6 + "/controls/sw/on" });

	// an empty file: no value is published, the device keeps working without an error
	drv.PollDevice(d2, true);
	what = "create_path poll of an empty file";
	CheckTopic(what, mqtt.m_lastPayload, rwTopic, "<none>");
	CheckTopic(what, mqtt.m_lastPayload, rwTopic + "/meta/error", "");
	// a command writes the value, the poll publishes it
	SendCommand(drv, rwTopic + "/on", "7");
	drv.PollDevice(d2, true);
	CheckTopic("create_path poll of a written file", mqtt.m_lastPayload, rwTopic, "7");
	// an edge control without a value executes the command: the impulse is written into the created file
	SendCommand(drv, topics + e6 + "/controls/sw/on", "1");

	// a write creates the removed file with its directory again
	RemoveTestTree(base + "/" + e1);
	SendCommand(drv, outOn, "3");
	CheckCreateState(drv, base, "a write without the directory of the device",
			"96.0000000000e1:W 96.0000000000e2:W 96.0000000000e3:A 96.0000000000e4:D 96.0000000000e5:W 96.0000000000e6:W",
			"96.0000000000e1/ 96.0000000000e1/out=[3] 96.0000000000e2/ 96.0000000000e2/rw=[7] 96.0000000000e5/ 96.0000000000e5/out=[5]"
			" 96.0000000000e6/ 96.0000000000e6/sw=[] 96.0000000000e6/sw-out=[1]");

	// a file instead of the directory of the device: the control can be neither opened nor created, so the device is deactivated
	// by the write and stays absent after the scan
	RemoveTestTree(base + "/" + e1);
	WriteTestFile(base + "/" + e1, "x");
	SendCommand(drv, outOn, "4");
	const char *blockedStates = "96.0000000000e1:A 96.0000000000e2:W 96.0000000000e3:A 96.0000000000e4:D 96.0000000000e5:W 96.0000000000e6:W";
	const char *blockedTree = "96.0000000000e1=[x] 96.0000000000e2/ 96.0000000000e2/rw=[7] 96.0000000000e5/ 96.0000000000e5/out=[5]"
			" 96.0000000000e6/ 96.0000000000e6/sw=[] 96.0000000000e6/sw-out=[1]";
	CheckCreateState(drv, base, "a write which can not create the file", blockedStates, blockedTree);
	CheckInactivePublished("create_path a write which can not create the file", mqtt, d1);
	CheckTopic("create_path a write which can not create the file", mqtt.m_lastPayload, topics + e1 + "/controls/out/meta/error", "w");
	drv.Rescan();
	CheckCreateState(drv, base, "a scan which can not create the file", blockedStates, blockedTree);
	// a command while the obstacle is still there: the device can not be activated, the command is ignored
	SendCommand(drv, outOn, "8");
	CheckCreateState(drv, base, "a command which can not create the file", blockedStates, blockedTree);
	// the obstacle is removed: a command activates the device at once (the file is created) and is executed
	RemoveTestFile(base + "/" + e1);
	SendCommand(drv, outOn, "9");
	CheckCreateState(drv, base, "a command after the obstacle is removed",
			"96.0000000000e1:W 96.0000000000e2:W 96.0000000000e3:A 96.0000000000e4:D 96.0000000000e5:W 96.0000000000e6:W",
			"96.0000000000e1/ 96.0000000000e1/out=[9] 96.0000000000e2/ 96.0000000000e2/rw=[7] 96.0000000000e5/ 96.0000000000e5/out=[5]"
			" 96.0000000000e6/ 96.0000000000e6/sw=[] 96.0000000000e6/sw-out=[1]");
	CheckTopic("create_path a command after the obstacle is removed", mqtt.m_lastPayload, topics + e1 + "/controls/out/meta/error", "");

	// a link to nowhere instead of the directory of the device: the directory can not be created. The scan which meets
	// the failure first logs it as an error (every attempt of the access check does), the next scans log it for debugging
	// only (the log mask of the check hides that)
	what = "create_path repeated failures to create the directory";
	RemoveTestTree(base + "/" + e1);
	if (symlink("no-such-dir", (base + "/" + e1).c_str()) < 0) {
		TestFail("%s: the link is not created (%d): %s", what.c_str(), errno, strerror(errno));
	}
	drv.DeactivateDevice(d1, "w", false); // it has been working, so the failure below is a new one
	const char *marker = "TEST: create_path scans of a device whose directory can not be created";
	int mask = app_setlogmask(LOG_UPTO(LOG_INFO)); // debug messages are not logged by these scans
	syslog(LOG_INFO, "%s", marker);
	drv.Rescan();
	drv.Rescan();
	app_setlogmask(mask);
	int dirErrs = CountLogLines(marker, "Unable to create directory"), accessErrs = CountLogLines(marker, "access error"),
		verifyErrs = CountLogLines(marker, "Unable to verify");
	syslog(LOG_INFO, "TEST: %s: device [%s] state %c; %d directory errors, %d access errors and %d verification errors are logged by 2 scans",
			what.c_str(), e1, DevState(d1), dirErrs, accessErrs, verifyErrs);
	// "retries" (2) attempts of the check of write access by the first of the scans
	if ((DevState(d1) != 'A') || (dirErrs != 2) || (accessErrs != 2) || (verifyErrs != 1)) {
		TestFail("%s: device [%s] state %c; %d directory errors, %d access errors and %d verification errors are logged by 2 scans"
				" instead of A; 2, 2, 1", what.c_str(), e1, DevState(d1), dirErrs, accessErrs, verifyErrs);
	}
	// the link is removed: a command activates the device at once (the directory and the file are created) and is executed
	RemoveTestFile(base + "/" + e1);
	SendCommand(drv, outOn, "9");
	CheckCreateState(drv, base, "a command after the link is removed",
			"96.0000000000e1:W 96.0000000000e2:W 96.0000000000e3:A 96.0000000000e4:D 96.0000000000e5:W 96.0000000000e6:W",
			"96.0000000000e1/ 96.0000000000e1/out=[9] 96.0000000000e2/ 96.0000000000e2/rw=[7] 96.0000000000e5/ 96.0000000000e5/out=[5]"
			" 96.0000000000e6/ 96.0000000000e6/sw=[] 96.0000000000e6/sw-out=[1]");
	// the file of the read-only control appears: the scan activates its device
	WriteTestFile(base + "/" + e3 + "/ro", "42");
	drv.Rescan();
	CheckCreateState(drv, base, "a scan after the file to read has appeared",
			"96.0000000000e1:W 96.0000000000e2:W 96.0000000000e3:W 96.0000000000e4:D 96.0000000000e5:W 96.0000000000e6:W",
			"96.0000000000e1/ 96.0000000000e1/out=[9] 96.0000000000e2/ 96.0000000000e2/rw=[7] 96.0000000000e3/ 96.0000000000e3/ro=[42]"
			" 96.0000000000e5/ 96.0000000000e5/out=[5] 96.0000000000e6/ 96.0000000000e6/sw=[] 96.0000000000e6/sw-out=[1]");
	drv.PollDevice(d3, true);
	CheckTopic("create_path poll of a read-only control", mqtt.m_lastPayload, roTopic, "42");

	// controls which can not be read deactivate their devices; the scan creates the file of the read/write control again,
	// but not the file of the read-only one
	RemoveTestFile(base + "/" + e3 + "/ro");
	RemoveTestFile(base + "/" + e2 + "/rw");
	drv.PollDevice(d3, true);
	drv.PollDevice(d2, true);
	CheckCreateState(drv, base, "polls without the files to read",
			"96.0000000000e1:W 96.0000000000e2:A 96.0000000000e3:A 96.0000000000e4:D 96.0000000000e5:W 96.0000000000e6:W",
			"96.0000000000e1/ 96.0000000000e1/out=[9] 96.0000000000e2/ 96.0000000000e3/"
			" 96.0000000000e5/ 96.0000000000e5/out=[5] 96.0000000000e6/ 96.0000000000e6/sw=[] 96.0000000000e6/sw-out=[1]");
	what = "create_path polls without the files to read";
	CheckTopic(what, mqtt.m_lastPayload, roTopic + "/meta/error", "r");
	CheckTopic(what, mqtt.m_lastPayload, rwTopic + "/meta/error", "rw");
	drv.Rescan();
	CheckCreateState(drv, base, "a scan without the files to read",
			"96.0000000000e1:W 96.0000000000e2:W 96.0000000000e3:A 96.0000000000e4:D 96.0000000000e5:W 96.0000000000e6:W",
			"96.0000000000e1/ 96.0000000000e1/out=[9] 96.0000000000e2/ 96.0000000000e2/rw=[] 96.0000000000e3/"
			" 96.0000000000e5/ 96.0000000000e5/out=[5] 96.0000000000e6/ 96.0000000000e6/sw=[] 96.0000000000e6/sw-out=[1]");
	CheckTopic("create_path a scan without the files to read", mqtt.m_lastPayload, rwTopic + "/meta/error", "");

	// the same files without create_path: a missing file is not created, and an empty file is a read error
	RemoveTestFile(base + "/" + e1 + "/out");
	{
		DrvConfig cfgOff;
		MQTTEmulator mqttOff("", 1234, 10);
		if (LoadConfigText(cfgOff, basePath, CreatePathConfigText(base, NULL)) < 0) {
			TestFail("create_path: config without create_path is not loaded");
		} else {
			OWFSDriverFS drvOff(cfgOff, mqttOff);
			mqttOff.Connect(&drvOff);
			drvOff.Init();
			drvOff.Rescan();
			OWDeviceData *o2 = drvOff.FindDevice(e2);
			if (o2 != NULL) {
				drvOff.PollDevice(o2, true);
			}
			CheckCreateState(drvOff, base, "off: a scan and a poll of an empty file",
					"96.0000000000e1:A 96.0000000000e2:A 96.0000000000e3:A 96.0000000000e4:D 96.0000000000e5:W 96.0000000000e6:W",
					"96.0000000000e1/ 96.0000000000e2/ 96.0000000000e2/rw=[] 96.0000000000e3/"
					" 96.0000000000e5/ 96.0000000000e5/out=[5] 96.0000000000e6/ 96.0000000000e6/sw=[] 96.0000000000e6/sw-out=[1]");
		}
	}

	RemoveTestTree(base);
	RemoveTestFile(blocker);
}


//
// prepare devices and run the scenario of TestDriverFS
//
void test(DrvConfig &cfg) {
	MQTTEmulator mqttDummy("", 1234, 10);
	TestDriverFS s(cfg, mqttDummy);
	OWDeviceData *dev0 = NULL, *dev1 = NULL, *dev2 = NULL, *devS = NULL;

	if (mqttDummy.Connect(&s) > 0) {
		if (s.AddDevice(DevId0, &dev0) != OWFSDriver::DEV_ADDED) {
			syslog(LOG_ERR, "Error adding device");
		}
		if (s.AddDevice(DevId1, &dev1) != OWFSDriver::DEV_ADDED) {
			syslog(LOG_ERR, "Error adding device");
		}
		if (s.AddDevice(DevId2, &dev2) != OWFSDriver::DEV_ADDED) {
			syslog(LOG_ERR, "Error adding device");
		}
		if (s.AddDevice("matuta") != OWFSDriver::DEV_CFG_ERR) {
			syslog(LOG_ERR, "Error readding device");
		}
		// devices configured with invalid scaling coefficients (see test.json) have to be rejected
		static const char *badScaleDevIds[] = {
			"99.000000000003", "99.000000000004", "99.000000000005", "99.000000000006",
			"99.000000000007", "99.000000000008", "99.000000000009"
		};
		for (const char *badId : badScaleDevIds) {
			if (s.AddDevice(badId) != OWFSDriver::DEV_CFG_ERR) {
				syslog(LOG_ERR, "Error: device [%s] with invalid scaling was not rejected", badId);
			}
		}
		if (s.AddDevice(DevIdDup) != OWFSDriver::DEV_CFG_ERR) {
			TestFail("device [%s] with the same mqtt_name of two controls is not rejected", DevIdDup);
		} else {
			syslog(LOG_INFO, "TEST: device [%s] with the same mqtt_name of two controls is rejected", DevIdDup);
		}
		if (s.AddDevice(DevIdS, &devS) != OWFSDriver::DEV_ADDED) {
			syslog(LOG_ERR, "Error adding device");
		}
		// DevIdL is not added: the driver has to find it by rescan
		if ((dev0 == NULL) || (dev1 == NULL) || (dev2 == NULL) || (devS == NULL)) {
			TestFail("test devices are not configured");
			return;
		}

		s.m_cnt = 1234;
		CreateDeviceControls(dev0, s.m_cnt);
		CreateDeviceControls(dev1, s.m_cnt);
		CreateDeviceControls(dev2, s.m_cnt);
		WriteTestFile(devS->m_controls.at("rw").m_owfsReadFName, "3");
		// device dir without control files: the 1st rescan finds the device but can not verify it
		string dirL = s.DevFile(DevIdL);
		syslog(LOG_INFO, "Creating device dir [%s]", dirL.c_str());
		if ((mkpath(dirL.c_str(), S_IFDIR|S_IRWXU) < 0) && (errno != EEXIST)) {
			syslog(LOG_ERR, "Unable to create directory [%s](%d):%s", dirL.c_str(), errno, strerror(errno));
		}

		s.VerifyControls(dev0, true);
		s.VerifyControls(dev1, true);
		s.VerifyControls(devS, true);
		s.VerifyControls(dev2, true);

		// dev0, dev1 and devS start as working devices. The 1st rescan comes 600 msec after their activation,
		// so periodic polls of dev0 and dev1 (poll_interval == rescan_interval) come 500 msec after every rescan
		TPoint startT = NOW;
		for (OWDeviceData *d : {dev0, dev1, devS}) {
			s.ActivateDevice(d);
			d->m_existance = OWDeviceData::DEV_WORKING;
		}
		// dev2 stays new, so its 1st poll is skipped
		s.ActivateDevice(dev2);

		s.EnqueueCtl(EEvtCtl::ECTL_NONE, startT + milliseconds(50));
		s.EnqueueCtl(EEvtCtl::ECTL_RESCAN, startT + milliseconds(600));

		// all the test actions are done by the driver thread (TestDriverFS::Rescan)
		std::thread t(&OWFSDriver::Mainloop, &s);
		t.join();

		s.CheckWindow(TEST_STEPS);
		if (s.GetStep() != TEST_STEPS) {
			TestFail("%d steps done instead of %d", s.GetStep(), TEST_STEPS);
		}
		// the stop of the driver removes all the topics of the published devices but the time stamps, whether the devices are
		// working (99.000000000000), not working any more (99.000000000001) or have never worked (97.0000000000c1);
		// nothing is published for the devices which have not been published
		string what = "stop of the driver";
		CheckDeviceRemoved(what, mqttDummy, DevId0, "controls/Time");
		CheckDeviceRemoved(what, mqttDummy, DevId1, "controls/Time");
		CheckDeviceRemoved(what, mqttDummy, DevIdS, "");
		CheckDeviceRemoved(what, mqttDummy, "97.0000000000c1", "");
		CheckDeviceUnpublished(what, mqttDummy, "99.000000000003");
		CheckDeviceUnpublished(what, mqttDummy, "97.0000000000d1");
	} else {
		syslog(LOG_ERR, "Error connecting to mqtt");
	}

}


int main(int argc, char *argv[])
{
	DrvConfig owfs_config;

	atexit(cleanup);

	app_setlogfile("owfstestout.log");
	syslog(LOG_INFO, "Started");

	if (owfs_config.Load("test.json") < 0) {
		exit(1);
	}
	syslog(LOG_INFO, "Config loaded Ok");

	CheckInvalidConfigs(owfs_config.GetBasePath());

	CheckConfigParsing(owfs_config.GetBasePath());

	CheckOwnet(owfs_config);

	CheckCreatePath(owfs_config.GetBasePath());

	CheckMqttCredentials(owfs_config.GetBasePath());

	CheckMqttClientId(owfs_config.GetBasePath());

	test(owfs_config);

	if (TestFailures > 0) {
		syslog(LOG_ERR, "TEST: %d check(s) failed", TestFailures);
	} else {
		syslog(LOG_INFO, "TEST: all checks passed");
	}
	syslog(LOG_INFO, "Test finished");

	exit((TestFailures > 0) ? 1 : 0);
	return 0;
}



