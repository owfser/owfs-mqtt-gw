//
// Bidirectional owfs to mqtt gateway. 
// Main file
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms

#include <iostream>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <sstream>
#include <chrono>
#include <thread>
#include <string>
#include <map>
#include <vector>

using namespace std;

#include <stdio.h>
#include <stdlib.h>
#include <dirent.h>
#include <getopt.h>
#include <syslog.h>
#include <signal.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/file.h>
#include <unistd.h>

#include <mosquittopp.h>

#include "mqtt_iface.h"
#include "mqtt_client.h"

#include "common_defs.h"
#include "file_logger.h"
#include "dev_config.h"
#include "owfs_drv_cfg.h"
#include "owfs_drv.h"
#include "owfs_drv_fs.h"
#include "owfs_drv_ownet.h"

USED static char s_RCSVersion[] = "$Id: owfs_mqtt_gw.cpp 577 2026-11-21 19:08:13Z maxwolf $";
USED static char s_RSCRev[] = "$Revision: 577 $";


const char *PidFileName = NULL;
int SysLogFacility = LOG_DAEMON;
int SysLogOptions = LOG_CONS;
const char *AppId = "owfs-mqtt-gw";
std::vector<DrvConfig *> DrvCfgPool;
std::vector<OWFSDriver *> DrvPool;
std::vector<MQTTClient *> MqttPool;
std::vector<std::thread> ThrdPool;

//
// PID file: the running instance is the one which holds an exclusive flock() on it.
// The lock is released by the system on any exit (even kill -9), so a file left by a finished
// instance does not block a start, and a reused PID can not be mistaken for a running instance.
// flock() (unlike fcntl() locks) is inherited by the child of fork() and stays while the child
// keeps the descriptor, so the file is locked before daemonization and written after it.
//
static int PidFd = -1; // locked PID file, kept open until the process exits

// PID stored in the file, -1 if there is none
static int ReadPidFile(int fd) {
	char buf[32];
	int pid = -1;
	ssize_t l = pread(fd, buf, sizeof(buf) - 1, 0);
	if (l > 0) {
		buf[l] = '\0';
		if (sscanf(buf, "%d", &pid) != 1) {
			pid = -1;
		}
	}
	return pid;
}

int LockPidFile() {
	if ((PidFileName == NULL) || (PidFileName[0] == '\0')) {
		return 1;
	}
	int fd = open(PidFileName, O_RDWR | O_CREAT, 0644);
	if (fd < 0) {
		syslog(LOG_ERR, "Unable to open PID file [%s] (%d): %s", PidFileName, errno, strerror(errno));
		return -1;
	}
	if (flock(fd, LOCK_EX | LOCK_NB) < 0) {
		int err = errno;
		if (err == EWOULDBLOCK) {
			syslog(LOG_ERR, "Other instance is running (PID=%d, PID file [%s]). Stop it first.", ReadPidFile(fd), PidFileName);
		} else {
			syslog(LOG_ERR, "Unable to lock PID file [%s] (%d): %s", PidFileName, err, strerror(err));
		}
		close(fd); // the file is left as it is: it belongs to the other instance
		return -1;
	}
	int oldPid = ReadPidFile(fd);
	if (oldPid >= 0) {
		syslog(LOG_INFO, "PID file [%s] is left by a finished instance (PID=%d) - reused", PidFileName, oldPid);
	}
	PidFd = fd;
	return 1;
}

// write own PID into the locked file (after fork() in daemon mode)
int WritePidFile() {
	if (PidFd < 0) {
		return 1;
	}
	char buf[32];
	int l = snprintf(buf, sizeof(buf), "%d\n", (int)getpid());
	if ((ftruncate(PidFd, 0) < 0) || (pwrite(PidFd, buf, l, 0) != l)) {
		syslog(LOG_ERR, "Unable to write PID file [%s] (%d): %s", PidFileName, errno, strerror(errno));
		return -1;
	}
	return 1;
}

// remove the PID file only if it is still the locked one (it could have been removed and created anew by another instance)
void CleanPidFile() {
	if (PidFd < 0) {
		return;
	}
	struct stat own, cur;
	if ((fstat(PidFd, &own) == 0) && (stat(PidFileName, &cur) == 0) && (own.st_dev == cur.st_dev) && (own.st_ino == cur.st_ino)) {
		syslog(LOG_INFO, "Cleaning up PID file [%s]", PidFileName);
		if (unlink(PidFileName) < 0) {
			syslog(LOG_ERR, "Unable to remove PID file [%s] (%d): %s", PidFileName, errno, strerror(errno));
		}
	} else {
		syslog(LOG_WARNING, "PID file [%s] has been replaced - left as it is", PidFileName);
	}
	close(PidFd); // releases the lock
	PidFd = -1;
}

//
// Stop signals and SIGHUP are never handled asynchronously: they are blocked in every thread
// and picked up synchronously by main() through sigwait()/sigtimedwait()
// SIGHUP is not a stop signal: it makes the log file reopened (log rotation)
//
static sigset_t StopSigSet;

// should be called before the first thread is created (signal mask is inherited by new threads)
void BlockStopSignals() {
	sigemptyset(&StopSigSet);
	sigaddset(&StopSigSet, SIGHUP);
	sigaddset(&StopSigSet, SIGINT);
	sigaddset(&StopSigSet, SIGTERM);
	sigaddset(&StopSigSet, SIGUSR1);
	int rc = pthread_sigmask(SIG_BLOCK, &StopSigSet, NULL);
	if (rc != 0) {
		syslog(LOG_ERR, "Unable to block stop signals (%d): %s", rc, strerror(rc));
	}
}

//
// SIGHUP: reopen the log file, so that it can be rotated
//
void ReopenLog() {
	syslog(LOG_NOTICE, "Got SIGHUP, reopening log file");
	int rc = app_reopenlog();
	if (rc > 0) {
		syslog(LOG_NOTICE, "Log file reopened");
	} else if (rc == 0) {
		syslog(LOG_NOTICE, "No log file to reopen: logging goes to syslog");
	} // else the failure has been reported to stderr, there is no log file to report it to
}

//
// Wait for a stop signal for up to timeoutSec seconds (forever if timeoutSec < 0)
// SIGHUP reopens the log file; then the infinite wait goes on and the timed one returns 0 (its caller just retries earlier)
// returns signal number or 0 if no stop signal has arrived
//
int WaitStopSignal(int timeoutSec) {
	int sig = 0;
	for (;;) {
		if (timeoutSec < 0) {
			int rc = sigwait(&StopSigSet, &sig);
			if (rc != 0) {
				syslog(LOG_ERR, "sigwait failed (%d): %s", rc, strerror(rc));
				return 0;
			}
		} else {
			struct timespec ts;
			ts.tv_sec = timeoutSec;
			ts.tv_nsec = 0;
			sig = sigtimedwait(&StopSigSet, NULL, &ts);
			if (sig <= 0) {
				return 0; // -1 means timeout (EAGAIN) or interruption (EINTR)
			}
		}
		if (sig != SIGHUP) {
			return sig;
		}
		ReopenLog();
		if (timeoutSec >= 0) {
			return 0;
		}
	}
}

//
// The mqtt connection of a configuration is given up: its broker does not accept the mqtt credentials, or TLS connection
// to it is not established in the allowed number of attempts. The gateway stops with an error.
// The handler is called by the thread of a mqtt client (see MQTTClient::SetFailureHandler()); main() waits
// for a stop signal, so it is woken up with one, and the reason (MQTTClient::Failure, 0 - none) tells it why
//
static std::atomic<int> MqttFailure(0);

static void OnMqttFailure(MQTTClient::Failure reason) {
	MqttFailure = reason;
	kill(getpid(), SIGTERM);
}

//
// Orderly shutdown, to be called from main() thread only
//
void StopAll() {
	for (auto dp: DrvPool) {
		dp->EnqueueCtl(EEvtCtl::ECTL_STOP, milliseconds(0));
	}
	// drivers clean up their mqtt topics while stopping, so wait for them before closing mqtt connections
	for (auto &tp: ThrdPool) {
		if (tp.joinable()) {
			tp.join();
		}
	}
	for (auto mp: MqttPool) {
		mp->Terminate();
	}
}


void Cleanup() {
	syslog(LOG_WARNING, "Finishing");
	for (auto dp: DrvPool) {
		delete dp;
	}
	this_thread::sleep_for(milliseconds(50));
	for (auto mp: MqttPool) {
		delete mp;
	}
	for (auto dcp: DrvCfgPool) {
		delete dcp;
	}
	mosqpp::lib_cleanup();
	CleanPidFile();
	closelog();
}


//
// Go to background; returns in the daemon process only.
// The working directory is kept: relative paths of -f (reopened by SIGHUP), -P (removed at exit)
// and base_path of configs are used after daemonization.
//
void Daemonize() {
	fflush(NULL); // otherwise the child would write its copy of unflushed stdio buffers once more
	int rc = fork();
	if (rc < 0) {
		syslog(LOG_ERR, "Unable to fork child process (%d): %s", errno, strerror(errno));
		CleanPidFile();
		exit(1);
	} else if (rc != 0) {
		syslog(LOG_INFO, "Child process %d forked as daemon", rc);
		_exit(0); // atexit handlers will not be executed and belong to the daemon now (along with stdio buffers)
	}
	// own session without controlling terminal: terminal hangup and ^C do not reach the daemon
	if (setsid() < 0) {
		syslog(LOG_ERR, "setsid failed (%d): %s", errno, strerror(errno));
	}
	// descriptors 0-2 stay open on /dev/null: otherwise files and sockets opened later get them
	// and anything written to stdout/stderr goes there (stdin/stdout/stderr FILEs stay valid)
	int fd = open("/dev/null", O_RDWR);
	if (fd < 0) {
		syslog(LOG_ERR, "Unable to open /dev/null (%d): %s", errno, strerror(errno));
	} else {
		dup2(fd, STDIN_FILENO);
		dup2(fd, STDOUT_FILENO);
		dup2(fd, STDERR_FILENO);
		if (fd > STDERR_FILENO) {
			close(fd);
		}
	}
	syslog(LOG_NOTICE, "Daemon process started (PID=%d)", (int)getpid());
}


void Usage(FILE *f, const char *appName) {
	fprintf(f, "usage: %s [-c configFile.json]+ [-s <syslog id>] [-f logfile.ext] [-l loglevel] [-h] [-d] [-P <pidFileName>] [-O ownetlibname.so]\n", appName);
}


int main(int argc, char *argv[])
{
    int c;
    bool daemon = false;
    std::vector<const char *> cfnPool;
    const char *owLibName = NULL;
    const char *logLevel = NULL;

	int rev;
	sscanf(s_RSCRev + 11, "%d", &rev);

    app_setlogmask(LOG_UPTO(LOG_INFO));

    while ( (c = getopt(argc, argv, "c:s:f:l:P:O:hdv")) != -1) {
        switch (c) {
        case 'c':
        	cfnPool.push_back(optarg);
            break;
        case 's':
        	AppId = optarg;
            break;
        case 'd':
        	daemon = true;
            break;
        case 'f':
        	fprintf(stderr, "Redirecting log output into [%s]\n", optarg);
        	app_setlogfile(optarg);
            break;
        case 'l':
        	logLevel = optarg; // applied after all the options: the mask depends on -f, which may come later
            break;
        case 'P':
        	PidFileName = optarg;
        	break;
        case 'O':
        	owLibName = optarg;
        	break;
        case 'v':
        	fprintf(stderr, "owfs-mqtt-gw rev. %d Copyright (C) 2017-2026 MaxWolf\n", rev);
        	exit(0);
        	break;
        case 'h':
        	Usage(stdout, argv[0]);
        	exit(0);
            break;
        case '?': // invalid option or missing argument, getopt has reported it already
        	Usage(stderr, argv[0]);
        	exit(1);
            break;
        default:
            //syslog(LOG_ERR, "getopt returned character code 0x%x", c);
        	break;
        }
    }
    if ((logLevel != NULL) && (_setlogmask_str(logLevel) < 0)) {
    	fprintf(stderr, "Invalid log level [%s]: EMERG, ALERT, CRIT, ERR, WARNING, NOTICE, INFO or DEBUG is expected\n", logLevel);
    	Usage(stderr, argv[0]);
    	exit(1);
    }

    if (cfnPool.size() == 0) {
    	cfnPool.push_back("/etc/owfs-mqtt-gw.conf");
    }

	if (app_openlog(AppId, SysLogOptions, SysLogFacility) < 0) {
		exit(1); // the log file given by -f can not be opened (reported to stderr): there would be no log, e.g. in daemon mode
	}
	syslog(LOG_INFO, "Starting owfs-mqtt-gw rev. %d Copyright (C) 2017-2026 MaxWolf", rev);

	for (size_t i = 0; i < cfnPool.size(); ++i) {
		DrvCfgPool.emplace_back(new DrvConfig);
		if (DrvCfgPool[i]->Load(string(cfnPool[i]), (int)i + 1) < 0) { // the number gives the default mqtt client id
			exit(1);
		}
		syslog(LOG_INFO, "Config %s loaded", cfnPool[i]);
	}
	

	// before daemonization: a second instance has to fail with exit code 1 seen by its starter
	// (Cleanup is not registered yet, so the PID file of the other instance stays intact)
	if (LockPidFile() < 0) {
		exit(1);
	}

	if (daemon) {
		Daemonize();
	}
	atexit(Cleanup);

	mosqpp::lib_init();

	BlockStopSignals(); // no thread is created yet at this point

	if (WritePidFile() < 0) { // own PID, so after daemonization
		exit(1);
	}

	int sig = 0; // stop signal received, if any
	int exitCode = 0;
	for (size_t i = 0; i < DrvCfgPool.size(); ++i) {
		MqttPool.emplace_back(new MQTTClient(DrvCfgPool[i]->GetMQTTCliId(), DrvCfgPool[i]->GetMQTTHost(), DrvCfgPool[i]->GetMQTTPort(), DrvCfgPool[i]->GetMQTTKeepAlive()));
		MqttPool[i]->SetCredentials(DrvCfgPool[i]->GetMQTTUsername(), DrvCfgPool[i]->GetMQTTPassword());
		MqttPool[i]->SetFailureHandler(OnMqttFailure);
		if (DrvCfgPool[i]->IsMQTTTLS() && (MqttPool[i]->SetTLS(DrvCfgPool[i]->GetMQTTCAFile(), DrvCfgPool[i]->GetMQTTCAPath(),
				DrvCfgPool[i]->GetMQTTCertFile(), DrvCfgPool[i]->GetMQTTKeyFile(), DrvCfgPool[i]->GetMQTTTLSVersion(),
				DrvCfgPool[i]->IsMQTTTLSInsecure(), DrvCfgPool[i]->GetMQTTTLSRetries()) < 0)) {
			// like a failure of Init() below: the instance of this configuration is not started
			syslog(LOG_ERR, "Unable to set up TLS of mqtt connection for %s", DrvCfgPool[i]->GetCfgFileName().c_str());
			continue;
		}
		OWFSDriver *od;
		if (DrvCfgPool[i]->GetOWServer().empty()) {
			od = new OWFSDriverFS(*DrvCfgPool[i], *MqttPool[i]);
		} else {
			od = new OWFSDriverOWNET(owLibName, *DrvCfgPool[i], *MqttPool[i]);
		}

		if (od->Init() < 0) {
			syslog(LOG_ERR, "Unable to initialize owfs instance access for %s", DrvCfgPool[i]->GetCfgFileName().c_str());
			delete od;
			continue;
		}
		DrvPool.emplace_back(od); // its index differs from i once some instance has failed to initialize, so od is used below

		syslog(LOG_INFO, "Establishing mqtt connection %s", DrvCfgPool[i]->GetMQTTCliId().c_str());
		int connected;
		while ((sig == 0) && ((connected = MqttPool[i]->Connect(od)) < 0)) {
			if (connected == MQTT_CONNECT_TLS_GIVEN_UP) {
				MqttFailure = MQTTClient::FAIL_TLS; // the same end as when the thread of the client gives the connection up
				break;
			}
			// retry pause which a stop signal can interrupt
			sig = WaitStopSignal((connected == MQTT_CONNECT_TLS_FAILED) ? MQTT_RECONNECT_DELAY_MAX : 60);
		}
		if ((sig != 0) || (MqttFailure != 0)) { // the failure may be the one of a client started before
			break;
		}

		syslog(LOG_INFO, "Starting driver instance for %s", DrvCfgPool[i]->GetCfgFileName().c_str());
		ThrdPool.emplace_back(&OWFSDriver::Mainloop, od);

		od->EnqueueCtl(EEvtCtl::ECTL_RESCAN, milliseconds(100));
	}
	if ((sig == 0) && (MqttFailure == 0)) {
		if (ThrdPool.empty()) {
			syslog(LOG_ERR, "No driver instance started");
			exitCode = 1; // startup failure, like the exit(1) cases above
		} else {
			sig = WaitStopSignal(-1);
		}
	}
	if (MqttFailure == MQTTClient::FAIL_AUTH) {
		syslog(LOG_ERR, "mqtt credentials of a configuration are not accepted by its broker, stopping");
		exitCode = 1;
	} else if (MqttFailure == MQTTClient::FAIL_TLS) {
		syslog(LOG_ERR, "TLS connection of a configuration to its mqtt broker is not established, stopping");
		exitCode = 1;
	} else if (sig != 0) {
		syslog(LOG_WARNING, "Got signal %d, stopping", sig);
	}
	StopAll();
	syslog(LOG_NOTICE, "Driver finished");

	return exitCode;
}
