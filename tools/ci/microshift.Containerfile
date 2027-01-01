# Pins for the VM lanes, never built: the builder of the VM disk and the
# MicroShift image the disk is made from. Dependabot bumps them, and the
# bump PR runs the VM lanes on the new disk.
FROM quay.io/centos-bootc/bootc-image-builder:latest@sha256:705513cdf429c3c02828b213a40ae37990499dcd95870ba70a64c505b2a43e5d AS bib
FROM ghcr.io/epheo/microshift:latest@sha256:64f642cae0989799fc684e4ac82b87b42b13a4557388fe44b91e02724fca988b
