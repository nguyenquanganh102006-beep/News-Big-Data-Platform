"""Build the separate functional Pig ETL probe, outside measurements."""
import argparse
from sdk_build import run

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True)
    parser.add_argument('--image',default='maven:3.9.9-eclipse-temurin-17')
    args=parser.parse_args();args.engine='pig'
    run(args)
