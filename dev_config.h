//
// owfs<->mqtt gateway/mapper/translator
// device configuration
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#pragma once
#include <regex>
#include <map>
#include <stdlib.h>
#include <errno.h>
#include <limits.h>
#include "control_cvt.h"
//
// value holder (could have some default value or assigned the explicit one)
//
template <typename T> class OptVal {
public:
	inline OptVal() { m_assigned = false; m_hasDefault = false; }
	inline OptVal(const T& v) { m_val = v; m_assigned = true;  m_hasDefault = false; }
	inline OptVal(const OptVal<T>& v) {
		m_val = v.m_val;
		m_assigned = v.m_assigned;
		m_defaultVal = v.m_defaultVal;
		m_hasDefault = v.m_hasDefault;
	}
	inline OptVal<T>& operator=(const OptVal<T>& v) { // copy only explicit values
		if (v.m_assigned) {
			m_val = v.m_val;
			m_assigned = true;
		}
		if (v.m_hasDefault) {
			m_defaultVal = v.m_defaultVal;
			m_hasDefault = true;
		}
		return *this;
	}

	inline T& operator=(const T& v) { // assign explicit value
		m_val = v;
		m_assigned = true;
		return m_val;
	}

	inline bool HasValue() const { return m_assigned || m_hasDefault; }
	inline bool Assigned() const { return m_assigned; }
	inline void SetDefault(const T& v) { m_defaultVal = v; m_hasDefault = true; }
	inline bool HasDefault() const { return m_hasDefault; }
	inline T Get() const { if (m_assigned) return m_val; else if (m_hasDefault) return m_defaultVal; else throw string("Inconsistent config processing! Conact developer for support!"); }
	inline T GetDefault() const { return m_defaultVal; }

#if !defined(DEBUG_BUILD)
private:
#endif
	T m_val;
	T m_defaultVal;
	bool m_assigned;
	bool m_hasDefault;
};

//
// Full template for device control - all values are optional and inherited by device regex pattern
//
class OWControlConfigTemplate {
public:
	// string m_name; // name is a key
	OptVal<string> m_type;
	OptVal<string> m_mqttName;
	OptVal<string> m_mqttType;
	OptVal<int> m_mqttOrder;
	OptVal<string> m_mqttMax; // published as it is given: a number or a string
	OptVal<string> m_mqttMin;
	OptVal<int> m_mqttQoS;
	OptVal<int> m_mqttRetain;
	OptVal<string> m_mqttUnits;
	OptVal<string> m_mqttRoom;
	OptVal<int> m_changesOnly;
	OptVal<string> m_read;
	OptVal<string> m_write;
	OptVal<int> m_updateDelay;
	OptVal<string> m_initVal;

	OptVal<string> m_readFmt;
	OptVal<string> m_pubFmt;
	OptVal<string> m_recvFmt;
	OptVal<string> m_writeFmt;

	OptVal<string> m_mult;
	OptVal<string> m_div;
	OptVal<string> m_offs;
};


//
// Actual device control config, propagated from templates and explicit declarations
//
class OWControlConfig {
public:
	// string m_name; // name is a key
	ControlCvt::DataType m_type; // if CDT_UNDEFINED then control is not properly defined
	ControlCvt::SeparateWriteControl m_swc;
	string m_mqttName;
	OptVal<string> m_mqttType;
	OptVal<int> m_mqttOrder;
	OptVal<string> m_mqttMax;
	OptVal<string> m_mqttMin;
	int m_mqttQoS;
	bool m_mqttRetain;
	OptVal<string> m_mqttUnits;
	OptVal<string> m_mqttRoom;
	int m_changesOnly;
	int m_read;
	int m_write;
	int m_updateDelay;
	OptVal<string> m_initVal;
	string m_separateWriteControlName;

	// m_readFmt, m_pubFmt, m_recvFmt, m_writeFmt - go to ControlData
	// m_mult, m_div, m_offs - go to ControlData type bound
	shared_ptr<ControlCvt> m_controlCvt;

	OWControlConfig() {
		m_controlCvt.reset();
		m_type = ControlCvt::DataType::CDT_UNDEFINED;
		m_swc = ControlCvt::SeparateWriteControl::SWC_NONE;
	}

	//
	// "read" value and plain "write" value: the whole string is an integer, the operation is enabled if it is not 0
	//
	static bool ParseFlag(const string &s, int &flag) {
		char *end;
		errno = 0;
		long v = strtol(s.c_str(), &end, 10);
		if ((end == s.c_str()) || (*end != '\0') || (errno != 0) || (v < INT_MIN) || (v > INT_MAX)) {
			return false;
		}
		flag = (int)v;
		return true;
	}

	//
	// "write" value: a flag (see ParseFlag) or "<level|edge|fall>,<file>" for a control written through
	// a separate file of the device
	//
	static bool ParseWrite(const string &s, int &write, ControlCvt::SeparateWriteControl &swc, string &swcName) {
		size_t p = s.find(',');
		if (p == string::npos) {
			swc = ControlCvt::SeparateWriteControl::SWC_NONE;
			swcName.clear();
			return ParseFlag(s, write);
		}
		const string kind = s.substr(0, p);
		if (kind == "level") {
			swc = ControlCvt::SeparateWriteControl::SWC_LEVEL;
		} else if (kind == "edge") {
			swc = ControlCvt::SeparateWriteControl::SWC_EDGE;
		} else if (kind == "fall") {
			swc = ControlCvt::SeparateWriteControl::SWC_FALL;
		} else {
			return false;
		}
		swcName = s.substr(p + 1);
		if (swcName.empty()) {
			return false;
		}
		write = 1;
		return true;
	}

	inline OWControlConfig& operator=(const OWControlConfigTemplate& v) { // copy from template
		if (m_controlCvt) {
			m_controlCvt.reset();
		}
		// "read" and "write" have no default values: the control or one of its templates has to specify them
		if (!v.m_read.HasValue() || !v.m_write.HasValue()) {
			throw string("\"") + (v.m_read.HasValue() ? "write" : "read")
				+ "\" is specified neither for the control nor for it in a matching template";
		}
		// assuming default values for all fmt's and scalers are ""
		if (v.m_type.Get().compare("int") == 0) {
			ControlCvtInt *cd = new ControlCvtInt(v.m_readFmt.Get(), v.m_pubFmt.Get(),
					v.m_recvFmt.Get(), v.m_writeFmt.Get());
			m_controlCvt.reset(cd); // owned from now on, so the throw below does not leak
			if (v.m_mult.Assigned() || v.m_div.Assigned() || v.m_offs.Assigned()) {
				if (!cd->SetScaling(v.m_mult.Get().c_str(), v.m_div.Get().c_str(), v.m_offs.Get().c_str())) {
					throw string("Invalid scaling: mult=\'") + v.m_mult.Get() + "\', div=\'" + v.m_div.Get()
						+ "\', offset=\'" + v.m_offs.Get() + '\'';
				}
			}
		} else if (v.m_type.Get().compare("float") == 0) {
			ControlCvtFloat *cd = new ControlCvtFloat(v.m_readFmt.Get(), v.m_pubFmt.Get(),
					v.m_recvFmt.Get(), v.m_writeFmt.Get());
			m_controlCvt.reset(cd); // owned from now on, so the throw below does not leak
			if (v.m_mult.Assigned() || v.m_div.Assigned() || v.m_offs.Assigned()) {
				if (!cd->SetScaling(v.m_mult.Get().c_str(), v.m_div.Get().c_str(), v.m_offs.Get().c_str())) {
					throw string("Invalid scaling: mult=\'") + v.m_mult.Get() + "\', div=\'" + v.m_div.Get()
						+ "\', offset=\'" + v.m_offs.Get() + '\'';
				}
			}
		} else if (v.m_type.Get().compare("text") == 0) {
			ControlCvtText *cd = new ControlCvtText(v.m_readFmt.Get().c_str(), v.m_pubFmt.Get().c_str(),
					v.m_recvFmt.Get().c_str(), v.m_writeFmt.Get().c_str());
			m_controlCvt.reset(cd);
		} else {
			m_type = ControlCvt::DataType::CDT_UNDEFINED;
			//return *this;
			throw string("Undefined type \'") + v.m_type.Get() +'\'';
		}
		if (!m_controlCvt->FormatError().empty()) {
			throw string("Invalid format: ") + m_controlCvt->FormatError();
		}
		if ((m_type != ControlCvt::DataType::CDT_UNDEFINED) && (m_type != m_controlCvt->Type())) {
			m_type = ControlCvt::DataType::CDT_UNDEFINED;
			//return *this;
			throw string("Conflicting controls type \'") + v.m_type.Get() +'\'';
		}


		m_type = m_controlCvt->Type();
		m_mqttName = v.m_mqttName.Get();
		m_mqttType = v.m_mqttType;
		m_mqttOrder = v.m_mqttOrder;
		m_mqttMax = v.m_mqttMax;
		m_mqttMin = v.m_mqttMin;
		m_mqttQoS = v.m_mqttQoS.Get();
		m_mqttRetain = v.m_mqttRetain.Get()>0 ? true:false;
		m_mqttUnits = v.m_mqttUnits;
		m_mqttRoom = v.m_mqttRoom;
		m_changesOnly = v.m_changesOnly.Get();
		if (!ParseFlag(v.m_read.Get(), m_read)) {
			throw string("Invalid read \'") + v.m_read.Get() + "\': an integer is expected";
		}
		if (!ParseWrite(v.m_write.Get(), m_write, m_swc, m_separateWriteControlName)) {
			throw string("Invalid write \'") + v.m_write.Get() + "\': an integer or <level|edge|fall>,<file> is expected";
		}
		m_updateDelay = v.m_updateDelay.Get();
		m_initVal = v.m_initVal;
		return *this;
	}

};


class OWDeviceConfigTemplate {
public:
	OWDeviceConfigTemplate() {
	}
	inline OWDeviceConfigTemplate& operator=(const OWDeviceConfigTemplate& v) { // selectively saturate from other template
		m_descr = v.m_descr;
		m_pollInterval = v.m_pollInterval;
		m_timeStamping = v.m_timeStamping;
		m_retries = v.m_retries;
		m_graceCycles = v.m_graceCycles;
		m_persist = v.m_persist;
		m_mqttQoS = v.m_mqttQoS;
		m_mqttRetain = v.m_mqttRetain;
		m_disabled = v.m_disabled;
		m_idTmpl = v.m_idTmpl;
		for(auto &p : v.m_controlTemplates) {
			m_controlTemplates[p.first] = p.second;
		}
		return *this;
	}
	// string m_id; // id is a key
	OptVal<string> m_descr;
	OptVal<int> m_pollInterval;
	OptVal<int> m_timeStamping;
	OptVal<int> m_retries;
	OptVal<int> m_graceCycles;
	OptVal<int> m_persist;
	OptVal<int> m_mqttQoS; // QoS of the controls which do not specify their own one in any template
	OptVal<int> m_mqttRetain; // retain flag of the values of the controls which do not specify their own one in any template
	OptVal<int> m_disabled;   // 1: the device is ignored, no operations are made with it

	regex m_idTmpl;
	map<string, OWControlConfigTemplate> m_controlTemplates;
};

