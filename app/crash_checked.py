"""The setup that gave most wrong answers in the crash plan (busy database, archive B, crash right after "done"), again, now with the check before "done".
  python crash_checked.py run crash-checked <rounds> <name>"""
import lab
crash = lab.plan("crash")
lab.plan = lambda name: [dict(c, done="checked") for c in crash if c["writers"] == 4 and c["fault"] == "C2" and c["archive"] == "B"]
if __name__ == "__main__": lab.main()
