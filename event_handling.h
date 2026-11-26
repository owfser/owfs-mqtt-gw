//
// owfs<->mqtt gateway/mapper/translator
// Event handling
//
// Copyright (C) 2017-2026 MaxWolf c3887343fb6df047a5e2a5abaf05bbe59c3d697c2aacf59c6fac616b294d3cbb
// SPDX-License-Identifier: GPL-3.0-or-later
// see https://www.gnu.org/licenses/ for license terms
//
#pragma once
#include <string>
#include <memory>
#include <map>
#include <list>
#include <queue>
#include <deque>
#include <regex>
#include <mutex>
#include <condition_variable>


template <typename EEvtType> class GenericEvent {
public:
	GenericEvent(TPoint when) {
		m_fireTime = when;
	}

	GenericEvent(milliseconds after) {
		m_fireTime = TClock::now() + after;
	}

	virtual ~GenericEvent() = default; // make dtor virtual
	// as per https://stackoverflow.com/a/30885842 we would need also
//    GenericEvent(GenericEvent<EEvtType>&&) = default;  // support moving
//    GenericEvent<EEvtType>& operator=(&&) = default;
//    GenericEvent(const GenericEvent<EEvtType>&) = default; // support copying
//    GenericEvent<EEvtType>& operator=(const GenericEvent<EEvtType>&) = default;

	inline EEvtType Type() const {
		return GetType();
	}

	inline const char *TypeName() const {
		return GetTypeName();
	}

	inline const TPoint& When() const {
		return m_fireTime;
	}

	template<typename EE> friend class GenericEventCmp;
#if !defined(DEBUG_BUILD)
protected:
#endif
	TPoint m_fireTime;

#if !defined(DEBUG_BUILD)
private:
#endif
	virtual EEvtType GetType() const = 0;
	virtual const char *GetTypeName() const = 0;
};

template<typename EEvtType> class GenericEventCmp {
public:
	bool operator()(unique_ptr<GenericEvent<EEvtType>> const &e1, unique_ptr<GenericEvent<EEvtType>> const &e2) {
	     return e1->m_fireTime > e2->m_fireTime;
	}
};

template<class ET> using EventQueue = std::priority_queue<unique_ptr<GenericEvent<ET>>, deque<unique_ptr<GenericEvent<ET>>>, GenericEventCmp<ET>>;


template<class EEvtType> class EventProcessor {
public:
	EventProcessor(int pollIntervalMs) {
		m_pollIntervalMs = pollIntervalMs;
	}
	void Enqueue(unique_ptr<GenericEvent<EEvtType>> e) {
		unique_lock<mutex> l(m_lock);
		DBGLOG(LOG_DEBUG, "enqueue by {%lld} ins evt=%s(%d) at {%lld} (after {%lld} msec)", NOWMSEC, e->TypeName(), e->Type(), TP2MSEC(e->When()), TP2MSEC(e->When()) - NOWMSEC);
		m_evtQ.push(move(e));
		DBGLOG(LOG_DEBUG, "queue contains %zu events", m_evtQ.size());
		m_cv.notify_all();
	}

	unique_ptr<GenericEvent<EEvtType>> WaitForNextEvent() {
	  TPoint wakeUpT;
	  unique_ptr<GenericEvent<EEvtType>> ep;

   		unique_lock<mutex> l(m_lock);

   		if (m_evtQ.empty()) {
   			wakeUpT = TClock::now() + milliseconds(m_pollIntervalMs);
   			DBGLOG(LOG_DEBUG, "eproc empty, to rewake at {%lld}", TP2MSEC(wakeUpT));
   		} else {
   			wakeUpT = m_evtQ.top()->When();
   			DBGLOG(LOG_DEBUG, "eproc to rewake at {%lld}, now has %zu events", TP2MSEC(wakeUpT), m_evtQ.size());
   		}

   		m_cv.wait_until(l, wakeUpT);

   		if (m_evtQ.empty()) {
   			DBGLOG(LOG_DEBUG, "eproc rewaked empty by {%lld}", NOWMSEC);
   			return ep;
   		}

   		TPoint ttr = m_evtQ.top()->When();
   		if (TP2MSEC(ttr) <= NOWMSEC) { // converted to msec to avoid sub-msec time skewing
   			ep = std::move(const_cast<std::unique_ptr<GenericEvent<EEvtType>>&>(m_evtQ.top()));
   			m_evtQ.pop();
   			DBGLOG(LOG_DEBUG, "eproc rewaked {%lld} to do %s(%d) by {%lld}, now has %zu events", TP2MSEC(ttr), ep->TypeName(), ep->Type(), NOWMSEC, m_evtQ.size());
   		} else {
   			DBGLOG(LOG_DEBUG, "eproc rewaked {%lld} pre by {%lld}, now has %zu events", TP2MSEC(ttr), NOWMSEC, m_evtQ.size());
   		}
   		return ep;
	}

	int GetPollingIntervalMs() {
		return m_pollIntervalMs;
	}

private:
	EventQueue<EEvtType> m_evtQ;
	int m_pollIntervalMs;
	mutex m_lock;
	condition_variable m_cv;
};

//
// nice helpers by Praetorian from https://stackoverflow.com/a/21174979
//
template<typename Derived, typename Base, typename Del>
std::unique_ptr<Derived, Del>
static_unique_ptr_cast( std::unique_ptr<Base, Del>&& p )
{
    auto d = static_cast<Derived *>(p.release());
    return std::unique_ptr<Derived, Del>(d, std::move(p.get_deleter()));
}

template<typename Derived, typename Base, typename Del>
std::unique_ptr<Derived, Del>
dynamic_unique_ptr_cast( std::unique_ptr<Base, Del>&& p )
{
    if(Derived *result = dynamic_cast<Derived *>(p.get())) {
        p.release();
        return std::unique_ptr<Derived, Del>(result, std::move(p.get_deleter()));
    }
    return std::unique_ptr<Derived, Del>(nullptr, p.get_deleter());
}
