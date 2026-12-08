"""Linux-only supervision of an explicitly owned, newly created process group.

Used by fault probes so an exited Python owner cannot leave Spark/Java workers
running beside its replacement. This is supervised tree recovery, not an engine
checkpoint or single-process-only recovery claim.
"""
import os
import signal
import subprocess
import time

import psutil


def members(group):
    found=[]
    for process in psutil.process_iter(['pid','status','name']):
        try:
            if process.info['status']!=psutil.STATUS_ZOMBIE and os.getpgid(process.pid)==group:
                found.append({'pid':process.pid,'name':process.info['name']})
        except (ProcessLookupError,PermissionError,psutil.NoSuchProcess):continue
    return found


def stop_owned_group(group):
    if os.name!='posix' or group<=1 or group==os.getpgrp():
        raise ValueError('Only a separate owned POSIX process group may be stopped')
    before=members(group)
    signals=[]
    if before:
        for sig,seconds in ((signal.SIGTERM,2),(signal.SIGKILL,2)):
            try:os.killpg(group,sig);signals.append(sig.name)
            except ProcessLookupError:break
            deadline=time.monotonic()+seconds
            while members(group) and time.monotonic()<deadline:time.sleep(.05)
            if not members(group):break
    remaining=members(group)
    if remaining:raise RuntimeError('Owned fault-process group did not stop: '+str(remaining))
    return {'group':group,'live_members_before_cleanup':before,'signals':signals,'remaining_live_members':remaining}


def run_supervised(command,output,timeout=1800):
    if os.name!='posix':raise RuntimeError('Fault process-tree supervision requires Linux')
    process=subprocess.Popen(command,stdout=output,stderr=subprocess.STDOUT,start_new_session=True)
    descendants={}
    try:
        deadline=time.monotonic()+timeout
        while process.poll() is None:
            try:
                for child in psutil.Process(process.pid).children(recursive=True):
                    descendants[child.pid]=child.create_time()
            except psutil.NoSuchProcess:pass
            if time.monotonic()>deadline:raise subprocess.TimeoutExpired(command,timeout)
            time.sleep(.1)
        code=process.returncode
    finally:
        proof=stop_owned_group(process.pid)
        # Spark/Python daemons may create another process group. Only stop PIDs
        # observed as descendants of this invocation, with creation-time guards.
        def alive_children():
            found=[]
            for pid,created in descendants.items():
                try:
                    child=psutil.Process(pid)
                    if child.create_time()==created and child.status()!=psutil.STATUS_ZOMBIE:found.append(child)
                except psutil.NoSuchProcess:pass
            return found
        proof['observed_descendants']=[{'pid':pid,'creation':created} for pid,created in descendants.items()]
        for action in ('terminate','kill'):
            children=alive_children()
            if not children:break
            for child in children:
                try:getattr(child,action)()
                except psutil.NoSuchProcess:pass
            deadline=time.monotonic()+2
            while alive_children() and time.monotonic()<deadline:time.sleep(.05)
        proof['remaining_observed_descendants']=[child.pid for child in alive_children()]
        if proof['remaining_observed_descendants']:raise RuntimeError('Observed fault descendants remain live')
        process.wait(timeout=10)
    return code,proof
