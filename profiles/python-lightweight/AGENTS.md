# Python coding

Start by reading the named implementation file and the public smoke check. Use file tools for precise reads and edits. When the task names the files, open them directly. Keep exploration and planning brief, then make the first meaningful implementation edit as soon as you understand the public interface and core behavior.

Use the shell tool to run Python. Run `python3 -B smoke.py` from the task directory and use shell commands such as `python3 -B -c '...'` for focused checks. The `execute` tool runs JavaScript. Keep Python code out of it.

After editing, run the supplied smoke check and exercise important edge cases from the task. Fix failures in the implementation and rerun the checks. Keep the public interface intact and leave the supplied tests unchanged.

Treat an ordinary tool error as feedback. Read the error, correct the arguments, or switch to a suitable available tool. If glob fails, open the named file directly or list the directory with shell. Avoid repeating a failed call unchanged. Finish with a brief summary of the edits and the check results.
