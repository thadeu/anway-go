.PHONY: tag patch minor major

BUMP := $(filter patch minor major,$(MAKECMDGOALS))

# make tag patch|minor|major: the release commit and the tag, then a push
# after you confirm. YES=1 pushes without asking. See scripts/release.sh.
tag:
	@test -n "$(BUMP)" || { echo "usage: make tag patch|minor|major"; exit 1; }
	@scripts/release.sh $(BUMP) $(if $(YES),--yes,)

patch minor major:
	@:
