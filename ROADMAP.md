# Next release priorities

1. **Live execution progress.** Stream bounded phase and step updates for
   admission, execution, verification, and cleanup. Keep the final JSON
   result machine-readable and exclude raw prompts and guest output.
2. **Low-resource execution on Apple Silicon.** Offer an opt-in profile
   with conservative context, generation, and worker resource limits.
   Measure peak unified-memory use and wall time on a representative
   lower-memory host.
3. **Reliable timeout cleanup and artifact recovery.** Keep cleanup on its
   own deadline, confirm worker identity and stop status, and recover
   allowlisted files when cleanup evidence permits. Test delayed stop
   confirmation and preserve the primary timeout alongside recovery receipts.
4. **Scalable, bounded multi-file artifact transport.** Move file content
   out of a single argument vector. Validate file and aggregate sizes,
   verify digests, and handle interrupted transfers without exposing a
   partial artifact set to verification.
5. **Detection of unproductive agent behavior.** Measure signals such as
   repeated tool calls and repeated failures without artifact changes.
   Evaluate false positives in diagnostics before using these signals to
   stop attempts.
