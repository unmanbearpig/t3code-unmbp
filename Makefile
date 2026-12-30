.PHONY: phone

# Agents: after implementing a change the user asked for, run this to send the APK without asking.
# Build the preview release APK from this branch and install it on the phone (adb, else Taildrop).
phone:
	t3-try --only android
