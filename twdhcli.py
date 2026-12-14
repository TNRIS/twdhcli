from __future__ import annotations
from colorama import init, Fore, Back, Style
import click
import ckanapi
import os
import sys
import json
from dotenv import dotenv_values
from datetime import datetime, date
from time import perf_counter
import logging
import csv
from pathlib import Path
from urllib.parse import urlparse
import subprocess
import traceback

import helpers as h
import helpers_clone as ch
import helpers_purge as ph

version = '0.12.0'

# Initialize Colorama
init(autoreset=True)

log = logging.getLogger(__name__)
FORMAT = '%(message)s'

formatter = logging.Formatter('%(asctime)s %(levelname)s %(message)s')
config = dotenv_values( ".env" )

def setup_logger(name, log_file, level=logging.INFO):

    handler = logging.FileHandler(log_file)
    handler.setFormatter(formatter)

    logger = logging.getLogger(name)
    logger.setLevel(level)
    logger.addHandler(handler)

    return logger


def get_patch_functions():
    return  {
        'example': patch_fn_example,
        'clear_data_dictionary': patch_fn_clear_data_dictionary,
        'set_title': patch_fn_set_title,
        'set_app_email': patch_fn_set_app_email,
        'clear_extras': patch_fn_clear_extras,
        'clear_gazetteer': patch_fn_clear_gazetteer,
        'clear_spatial_data': patch_fn_clear_spatial_data,
        'clear_spatial_data_full': patch_fn_clear_spatial_data_full,
        'set_spatial_data': patch_fn_set_spatial_data,
        'set_data_admin_approved': patch_fn_set_data_admin_approved,
        'set_collection_method_description': patch_fn_set_collection_method_description,
        'fix_empty_date_ranges': patch_fn_fix_empty_date_ranges,
        'fix_empty_date_ranges_and_update_types': patch_fn_fix_empty_date_ranges_and_update_types,
        'fix_empty_date_ranges_and_collection_methods': patch_fn_fix_empty_date_ranges_and_collection_methods,
        'validate_datasets': patch_fn_validate_datasets,
        'fix_place_keywords': patch_fn_fix_place_keywords,
    }

@click.group()
@click.option('--host',
              required=False,
              help='TWDH CKAN host, usually https://txwaterdatahub.org')
@click.option('--apikey',
              required=False,
              help='TWDH CKAN API key to use if authentication is required.')
@click.option('--test-run',
              is_flag=True,
              default=False,
              help='Show less information.')
@click.option('--quiet',
              is_flag=True,
              help='Show less information.')
@click.option('--debug',
              is_flag=True,
              help='Show debugging messages.')
@click.option('--logfile',
              type=click.Path(),
              default='./twdhcli.log',
              show_default=True,
              help='The full path of the main log file.')
@click.version_option(version)
@click.pass_context
def twdhcli(ctx, host, apikey, test_run, quiet, debug, logfile):
    """\b
       __               ____         ___
      / /__      ______/ / /_  _____/ (_)
     / __/ | /| / / __  / __ \/ ___/ / /
    / /_ | |/ |/ / /_/ / / / / /__/ / /
    \__/ |__/|__/\__,_/_/ /_/\___/_/_/

    TWDH-specific CKAN maintenance commands 
    """

    logger = setup_logger('mainlogger', logfile,
                          logging.DEBUG if debug else logging.INFO)

    def logecho(message, level='info'):
        """helper for logging to file and console"""
        if level == 'error':
            logger.error(message)
            click.echo(Fore.RED + '🔴 ' + 
                message, err=True) if not quiet else True
        elif level == 'warning':
            logger.warning(message)
            click.echo(Fore.YELLOW + '🟡 ' +
                Fore.WHITE + message) if not quiet else True
        elif level == 'debug':
            logger.debug(message)
            click.echo('🟢🟢 ' +
                Fore.WHITE + message) if debug else False
        elif level == 'note':
            logger.debug(message)
            click.echo('🟢 ' +
                Fore.GREEN + message) if not quiet else True
        elif level == 'detail':
            logger.debug(message)
            click.echo('🔵 ' +
                Fore.BLUE + message) if not quiet else True
        elif level == 'info':
            logger.debug(message)
            click.echo('⚪️ ' + Fore.WHITE + message) if not quiet else True
        elif level == 'exit':
            logger.debug(message)
            click.echo('⚫️ ' + Fore.WHITE + message) if not quiet else True
        elif level == 'celebration':
            logger.debug(message)
            click.echo('🎉 ' + Fore.MAGENTA + message) if not quiet else True
        elif level == 'divider':
            click.echo('🟣 ' + Fore.MAGENTA + '-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-=+=-') if not quiet else True
        else:
            logger.info(message)
            click.echo(Fore.GREEN + message) if not quiet else True

    logecho('Starting twdhcli/%s ...' % version, 'detail')

    if not os.path.exists("./.env"):
        logecho('.env file not found', level='warning')

    if apikey == None:
        # apikey not passed as a parameter, check config
        apikey = config.get("apikey",None) 
        if apikey == None:
            logecho("Cannot continue: --apikey parameter not set and APIKEY not found in .env.secrets","error")
            exit(1)

    if host == None:
        # host not passed as a parameter, check config
        host = config.get("host",None) 
        if host == None:
            logecho("Cannot continue: --host parameter not set and TWDH_HOST not found in .env","error")
            exit(1)

    # log into CKAN
    try:
        # Set up remote
        twdh = ckanapi.RemoteCKAN(host, apikey=apikey,
                            user_agent='twdhcli/' + version)
        # Try to get status
        twdh.action.status_show()
    except Exception as e:
        logecho('Cannot connect to host %s' % host, level='error')
        sys.exit()
    else:
        logecho('Connected to host %s' % host, "detail")

    ctx.obj['twdh'] = twdh
    ctx.obj['logecho'] = logecho
    ctx.obj['test_run'] = test_run
    ctx.obj['apikey'] = apikey
    ctx.obj['host'] = host

    if not h.apikey_validates(ctx,apikey):
        logecho("Cannot continue: --apikey parameter value is not a valid key","error")
        exit(1)


@twdhcli.command()
@click.option('--dest',
              type=click.Path(),
              default='./twdh-reports/twdh-snapshots',
              show_default=True,
              help='The full path of the CSV output file.')
@click.pass_context
def snapshot(ctx,dest):
    """
    Create JSON snapshot files for datasets, applications and organizations
    """
    h.snapshot(ctx,dest)

@twdhcli.command()
@click.option('--dest',
              type=click.Path(),
              default='./twdh-reports/twdh-dpp-reports',
              show_default=True,
              help='The full path of the CSV output file.')
@click.pass_context
def dpp_resources(ctx,dest):
    """
    Create Datepusher Plus status report
    """
    h.dpp_resources(ctx,dest)


@twdhcli.command()
@click.option('--dest',
              type=click.Path(),
              default='./twdh-reports/twdh-tag-reports',
              show_default=True,
              help='The full path of the CSV output file.')
@click.pass_context
def tag_report(ctx,dest):
    """
    Create Tag report
    """
    h.tag_report(ctx,dest)


@twdhcli.command()
@click.pass_context
def list_patch_functions(ctx ):
    """
    Patch datasets
    """

    twdh = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    patch_fn_dict = get_patch_functions()

    for patch_fn in patch_fn_dict:
        logecho( "{}".format(patch_fn), "info" )



@twdhcli.command()
@click.option('--patch-fn',
              required=True,
              default=None,
              help='patch function to apply')
@click.option('--ids',
              required=False,
              default=None,
              help='list of dataset ids to patch')
@click.option('--patch-data',
              required=False,
              default=None,
              help='JSON blob containing patch values')
@click.option('--dataset-type',
              required=False,
              default="dataset",
              help='dataset or application')
@click.option('--confirm-each',
              default=False,
              is_flag=True,
              help='Confirm each patch operation instead of just once at the start')
@click.option('--skip-snapshot',
              default=False,
              is_flag=True,
              help='Don\'t prompt for snapshot, and don\'t create a snapshot')
@click.option('--force',
              default=False,
              is_flag=True,
              help='Don\'t bail out on errors when processing multiple datasets')
@click.pass_context
def patch_datasets(ctx, patch_fn, ids, patch_data, dataset_type, confirm_each, skip_snapshot, force):
    """
    Patch datasets
    """

    ctx.obj['force'] = force

    twdh = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    patch_fn_dict = get_patch_functions()

    if patch_fn not in patch_fn_dict:
        logecho( "Patch function does not exist: {}".format(patch_fn), "info" )
        return

    if force:
        logecho( "Force enabled, patch_datasets will continue processing after running into an error", "warning" )

    if not skip_snapshot and click.confirm('🟢 Take a snapshot before running patches?', default=True):
        h.snapshot( ctx, './twdh-snapshots' )
    else:
        logecho( "Skipped snapshot!", "warning" )

    datasets = h.fetch_datasets(ctx, ids, dataset_type)

    # Confirm patch operation
    if ids:
        logecho( "Prepared to patch the following datasets", 'warning')
        for dataset in datasets:
            logecho( "- {} ({})".format(dataset.get("title"),dataset.get("id")), 'info')
        if not confirm_each:
            if click.confirm('🟢 Proceed with all patches?'):
                logecho( "Proceeding with patches ...", "info" )
            else: 
                logecho( "Operation cancelled", "exit" )
                sys.exit(0)
    else:
        if not confirm_each:
            if click.confirm('🟢 Proceed with patching {} {}s?'.format(len(datasets), dataset_type)):
                logecho( "Proceeding with patches ...", "info" )
            else: 
                logecho( "Operation cancelled", "exit" )
                return

    if patch_data:
        try:
            data_dict = json.loads(patch_data)
        except json.JSONDecodeError:
            logecho("Error: Could not decode JSON '{}'".format(patch_data), 'error')
            return False
        except Exception as e:
            logecho("An unexpected error occurred: {}".format(e), 'error')
            return False
    else:
        data_dict = {}
        logecho( "Patch data is an empty dict", "warning" )

    c = 0
    for dataset in datasets:
        c += 1
        logecho( "{}) About to patch {} ({})".format(c,dataset.get("title"),dataset.get("id")), 'info')
        if confirm_each:
            if click.confirm('🟢 Proceed with patch?'):
                logecho( "Proceeding with patch ...", "info" )
            else: 
                logecho( "Patch cancelled", "warning" )
                continue
        try:
            # Run patch function
            if patch_fn_dict[patch_fn](ctx,dataset,data_dict):
                logecho( "... patched", 'info')
            elif test_run:
                logecho( "... patched skipped by test_run", 'info')
            else:
                logecho( "... patched failed", 'info')

        except Exception as e:
            logecho( e, 'error' )

def patch_fn_example(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    try:
        logecho('This is an example patch function', 'info')    
        
        if test_run:
            return False

        # Make API action call here, for example ...
        # remote.action.status_show()

    except Exception as e:
        if str(e) == 'Not found':
            logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
            return False
        else:
            logecho("Error: {}".format(e), 'error')
            return False

    return True


def patch_fn_fix_place_keywords(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    extras = dataset.get("extras",{})
    found = False
    for extra in extras:
        if extra.get('key') == 'placeKeywords':
            place_keywords = extra.get('value','')
            logecho( "{}".format( place_keywords ) )

            if place_keywords == 'Statewide':
                place_keywords = 'Texas'

            try:
                if test_run:
                    return False

                remote.action.package_patch( id=dataset.get("id"), place_keywords="{}".format( place_keywords ) )

            except Exception as e:
                if str(e) == 'Not found':
                    logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
                    return False
                else:
                    logecho("Error: {}".format(e), 'error')
                    return False
            
            found = True

    return True

def patch_fn_validate_datasets(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']
    force = ctx.obj['force']

    try:
        if test_run:
            return False

        remote.action.package_patch( id=dataset.get("id") )

    except Exception as e:
        logecho( "Dataset {} does not validate: {}".format( dataset['name'], e ), 'error' )
        if not force:
            logecho( "Bailing out: enable --force to prevent bailouts", 'error' )
            sys.exit(1)

    return True


def patch_fn_fix_empty_date_ranges(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    if 'date_range' in dataset:
        logecho( dataset['date_range'], 'info' )
        logecho( 'Date range exists, skipping ...', 'info' )
    else:
        logecho( 'No date range!', 'info' )

        try:
            if test_run:
                return False

            remote.action.package_patch( id=dataset.get("id"), date_range="no date range" )

        except Exception as e:
            if str(e) == 'Not found':
                logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
                return False
            else:
                logecho("Error: {}".format(e), 'error')
                return False
    return True

def patch_fn_fix_empty_date_ranges_and_update_types(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    if 'date_range' in dataset:
        logecho( dataset['date_range'], 'info' )
        logecho( 'Date range exists, skipping ...', 'info' )
    else:
        logecho( 'No date range!', 'info' )

        try:
            if test_run:
                return False

            remote.action.package_patch( id=dataset.get("id"), date_range="no date range", update_type="none", primary_tags = 'administrative', tag_string='administrative' )

        except Exception as e:
            if str(e) == 'Not found':
                logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
                return False
            else:
                logecho("Error: {}".format(e), 'error')
                return False
    return True


def patch_fn_fix_empty_date_ranges_and_collection_methods(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    if 'date_range' in dataset:
        logecho( dataset['date_range'], 'info' )
        logecho( 'Date range exists, skipping ...', 'info' )
    else:
        logecho( 'No date range!', 'info' )

        try:
            if test_run:
                return False

            remote.action.package_patch( id=dataset.get("id"), date_range="no date range", collection_method="survey" )

        except Exception as e:
            if str(e) == 'Not found':
                logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
                return False
            else:
                logecho("Error: {}".format(e), 'error')
                return False
    return True


def patch_fn_clear_extras(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    try:
        if test_run:
            return False

        if "extras" in dataset:
            remote.action.package_patch( id=dataset.get("id"), extras=[] )

    except Exception as e:
        if str(e) == 'Not found':
            logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
            return False
        else:
            logecho("Error: {}".format(e), 'error')
            return False

    return True

def patch_fn_clear_gazetteer(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    try:
        if test_run:
            return False

        if "gazetteer" in dataset:
            remote.action.package_patch( id=dataset.get("id"), gazetteer=None )

    except Exception as e:
        if str(e) == 'Not found':
            logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
            return False
        else:
            logecho("Error: {}".format(e), 'error')
            return False

    return True

def patch_fn_clear_spatial_data(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    try:
        if test_run:
            return False

        remote.action.package_patch( id=dataset.get("id"), spatial_extent="", spatial_full="" )

    except Exception as e:
        if str(e) == 'Not found':
            logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
            return False
        else:
            logecho("Error: {}".format(e), 'error')
            return False

    return True
    
def patch_fn_clear_spatial_data_full(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    try:
        if test_run:
            return False

        remote.action.package_patch( id=dataset.get("id"), spatial_extent="", spatial_full="" )

    except Exception as e:
        if str(e) == 'Not found':
            logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
            return False
        else:
            logecho("Error: {}".format(e), 'error')
            return False

    return True


def patch_fn_set_spatial_data(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    spatial_extent = data.get('spatial_extent') or data.get('spatial_simp', '{}')
    spatial_full = data.get('spatial_full', '{}')

    try:
        json.loads(spatial_extent)

    except json.JSONDecodeError as e:
        logecho(f"JSON parsing error on spatial_extent: {e}, value: {spatial_extent}", 'error')

    try:
        json.loads(spatial_full)

    except json.JSONDecodeError as e:
        logecho(f"JSON parsing error on spatial_full: {e}, value: {spatial_full}",'error')

    try:
        if test_run:
            return False

        remote.action.package_patch( id=dataset.get("id"), spatial_extent=spatial_extent, spatial_full=spatial_full )

    except Exception as e:
        if str(e) == 'Not found':
            logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
            return False
        else:
            logecho("Error: {}".format(e), 'error')
            return False

    return True


def patch_fn_set_data_admin_approved(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    try:
        if test_run:
            return False

        remote.action.package_patch( id=dataset.get("id"), data_admin_approved=data['data_admin_approved'] )

    except Exception as e:
        if str(e) == 'Not found':
            logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
            return False
        else:
            logecho("Error: {}".format(e), 'error')
            return False

    return True


def patch_fn_set_collection_method_description(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    try:
        if test_run:
            return False

        remote.action.package_patch( 
            id=dataset.get("id"), 
            collection_method_description=data['collection_method_description'] 
        )

    except Exception as e:
        if str(e) == 'Not found':
            logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
            return False
        else:
            logecho("Error: {}".format(e), 'error')
            return False

    return True

def patch_fn_clear_data_dictionary(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    try:
        if test_run:
            return False

        remote.action.package_patch( id=dataset.get("id"), data_dictionary="" )

    except Exception as e:
        if str(e) == 'Not found':
            logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
            return False
        else:
            logecho("Error: {}".format(e), 'error')
            return False

    return True


def patch_fn_set_title(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    try:
        if test_run:
            return False

        remote.action.package_patch( id=dataset.get("id"), title=data['title'] )

    except Exception as e:
        if str(e) == 'Not found':
            logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
            return False
        else:
            logecho("Error: {}".format(e), 'error')
            return False

    return True

def patch_fn_set_app_email(ctx,dataset,data):

    remote = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    try:
        if test_run:
            return False

        remote.action.package_patch( id=dataset.get("id"), data_contact_email=data['email'] )

    except Exception as e:
        if str(e) == 'Not found':
            logecho( "Error: dataset {} not found".format(dataset.get("id")), 'error')
            return False
        else:
            logecho("Error: {}".format(e), 'error')
            return False

    return True


@twdhcli.command()
@click.option('--patch-file',
              required=True,
              default=None,
              help='JSON file containing patch data')
@click.option('--confirm-each',
              default=False,
              is_flag=True,
              help='Confirm each patch operation instead of just once at the start')
@click.option('--ids',
              required=False,
              default=None,
              help='Space-separated list of dataset ids to patch')
@click.pass_context
def migrate_spatial(ctx, patch_file, confirm_each, ids):
    """
    Migrate spatial data to remove old GZTR model and use new model with dedicated table for `spatial_full` and move `gazettteer.spatial_simp` to `spatial_extent`
    """

    twdh = ctx.obj['twdh']
    logecho = ctx.obj['logecho']

    try:
        with open(patch_file, "r") as file:
            patch_data = json.load(file)
    except FileNotFoundError:
        logecho("Error: The file was not found.", 'error')
        sys.exit(1)
    except json.JSONDecodeError as e:
        logecho(f"Error: Could not decode JSON from '{patch_file}'. Check if the file contains valid JSON.", 'error')
        logecho( f"{e}", 'error' )
        sys.exit(1)
    except Exception as e:
        logecho(f"An unexpected error occurred: {e}", 'error')
        sys.exit(1)
    logecho( "Restoring spatial data from {} ...".format(patch_file), "info" )

    if ids is not None:
        dataset_filter = ids.split(' ')
        logecho( "Limiting migration to the following datasets: {}".format(ids), 'info' )
    else:
        dataset_filter = []

    if not confirm_each:
        logecho( "Hint: Use --confirm-each if you want to confirm one at a time", "note" )
        if click.confirm('🟢 Proceed with all patches from {}? '.format(patch_file)):
            logecho( "Proceeding with patches ...", "info" )
        else: 
            logecho( "Operation cancelled", "warning" )
            sys.exit(0)
        confirm_all = False
    else:
        confirm_all = True

    for dataset in patch_data['results']:

        if len(dataset_filter) == 0 or dataset.get('id') in dataset_filter or dataset.get('name') in dataset_filter:

            run_patch = True

            gztr_dict = next((d for d in dataset['extras'] if d['key'] == 'gazetteer' ), None)

            if gztr_dict is not None:

                try:
                    gztr = json.loads( gztr_dict['value'] )
                except json.JSONDecodeError:
                    logecho("Error: Could not decode JSON '{}'".format(patch_data), 'error')
                    sys.exit(1)
                except Exception as e:
                    logecho("An unexpected error occurred: {}".format(e), 'error')
                    sys.exit(1)

                logecho( "", "divider" )
                logecho( "Migrating {}".format( dataset['name'] ), 'info' )

                old_spatial_full = gztr.get('spatial_full', None)
                old_spatial_simp = gztr.get('spatial_simp', None)

                if old_spatial_full != None or old_spatial_simp != None:
                    
                    logecho( "Spatial data found for dataset \"{}\"".format(dataset['name']), "info" )

                    if confirm_all:
                        if click.confirm("🟢 Proceed to patch dataset \"{}\"? ".format(dataset['name']), abort=False, default=True):
                            run_patch = True
                        else: 
                            logecho( "Patch cancelled", "warning" )
                            run_patch = False

                    if run_patch:
                        if patch_fn_set_spatial_data( ctx, dataset, {
                                "spatial_simp": old_spatial_simp,
                                "spatial_full": old_spatial_full
                            }):
                            logecho( "... patched", "info" )
                        else:
                            logecho( "Error patching dataset \"{}\"".format(dataset['name']), "info" )

                else:
                    logecho( "No spatial data found in gazetteer attribute for \"{}\"".format(dataset['name']), "info" )
            else:
                #print( dataset['extras'] )
                logecho( "No gazetteer attribute found", "info" )

@twdhcli.command()
@click.option('--patch-file',
              required=True,
              default=None,
              help='JSON file containing patch data')
@click.option('--confirm-each',
              default=False,
              is_flag=True,
              help='Confirm each patch operation instead of just once at the start')
@click.pass_context
def restore_spatial(ctx, patch_file, confirm_each):
    """
    Restore spatial data to datasets

    Args:
        ctx (dict): context
        patch_file (str): JSON file containing spatial data to be restored
        confirm_each (bool): prompt before patching each dataset

    """


    logecho( "ERROR: This function needs to be updated to work with the spatial_data.jsonl snapshot files", "info" )
    sys.exit(1)

    twdh = ctx.obj['twdh']
    logecho = ctx.obj['logecho']

    logecho( "Restoring spatial data from {} ...".format(patch_file), "info" )

    if not confirm_each:
        logecho( "Hint: Use --confirm-each if you want to confirm one at a time", "note" )
        if click.confirm('🟢 Proceed with all patches from {}? '.format(patch_file)):
            logecho( "Proceeding with patches ...", "info" )
        else: 
            logecho( "Operation cancelled", "warning" )
            sys.exit(0)
        confirm_all = False
    else:
        confirm_all = True

    with open(patch_file) as file:
        for line in file:

            logecho( "", "divider" )
            run_patch = True

            data = json.loads(line)

            spatial_extent = data.get('spatial_extent',None)
            spatial_extent_full = data.get('spatial_extent_full',None)

            print( data['id'] )
            print( spatial_extent )
            print( spatial_extent_full )

    sys.exit(1)


    for dataset in patch_data['results']:

        logecho( "", "divider" )
        run_patch = True

        spatial_full = None
        spatial_extent = None
        if not spatial_extent:
            spatial_extent = dataset.get('spatial_extent',None)
        if not spatial_full:
            spatial_full = dataset.get('spatial_full',None)   

        if spatial_full != None or spatial_extent != None:

            logecho( "Spatial data found for dataset \"{}\"".format(dataset['name']), "info" )

            if confirm_all:
                if click.confirm("🟢 Proceed to patch dataset \"{}\"? ".format(dataset['name']), abort=False, default=True):
                    run_patch = True
                else: 
                    logecho( "Patch cancelled", "warning" )
                    run_patch = False

            if run_patch:
                if patch_fn_set_spatial_data( ctx, dataset, {
                        "spatial_extent": spatial_extent,
                        "spatial_full": spatial_full
                    }):
                    logecho( "... patched", "info" )
                else:
                    logecho( "Error patching dataset \"{}\"".format(dataset['name']), "info" )

        else:
            logecho( "No spatial data found for \"{}\"".format(dataset['name']), "info" )


@twdhcli.command()
@click.option('--new-size',
              required=True,
              default=32000,
              help='Maximum size for spatial_simp')
@click.option('--ids',
              required=False,
              default=None,
              help='list of dataset ids to patch')
@click.option('--confirm-each',
              default=False,
              is_flag=True,
              help='Confirm each patch operation instead of just once at the start')
@click.option('--allow-enlarge',
              default=False,
              is_flag=True,
              help='Do not resize spatial_simp to be larger than it already is. This should be set to false in the case that for instance you resized to 4K and you want to resize back to 32K and not have the previously shrunk extents stay at their shrunken size.')
@click.option('--skip-snapshot',
              default=False,
              is_flag=True,
              help='Don\'t prompt for snapshot, and don\'t create a snapshot')

@click.pass_context
def update_spatial_simp(ctx, new_size, ids, confirm_each, allow_enlarge, skip_snapshot):
    """
    Update spatial_simp to new_size
    """

    twdh = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    if not skip_snapshot and click.confirm('🟢 Take a snapshot before running patches?', default=True):
        h.snapshot( ctx, './twdh-snapshots' )
    else:
        logecho( "Skipped snapshot!", "warning" )

    datasets = h.fetch_datasets(ctx, ids, "dataset")

    # Confirm patch operation
    if ids:
        logecho( "Prepared to update spatial_simp in the following datasets", 'warning')
        for dataset in datasets:
            logecho( "- {} ({})".format(dataset.get("title"),dataset.get("id")), 'info')
        if not confirm_each:
            if click.confirm('🟢 Proceed with all updating spatial_simp?'):
                logecho( "Proceeding with updating spatial_simp ...", "info" )
            else: 
                logecho( "Operation cancelled", "exit" )
                sys.exit(0)
    else:
        if not confirm_each:
            if click.confirm('🟢 Proceed with updating spatial_simp on {} {}s?'.format(len(datasets), "dataset")):
                logecho( "Proceeding with updating spatial_simp ...", "info" )
            else: 
                logecho( "Operation cancelled", "exit" )
                return

    for dataset in datasets:

        try:
            spatial_extents = twdh.action.spatial_extents_show(id=dataset.get("id"))


        except Exception as e:
            logecho( e )
            sys.exit()

        spatial_full = spatial_extents.get("spatial_extent_full", None)
        spatial_extent = dataset.get("spatial_extent", None)

        if spatial_full:

            if not allow_enlarge and spatial_extent and len(json.dumps(spatial_extent)) < new_size:

                logecho( "+ {} ({}) spatial_simp = {} already less than {}".format(
                    dataset.get("title"),
                    dataset.get("id"),
                    len(spatial_extent),
                    new_size
                ), 'info')

            else:

                logecho( "About to patch {} ({})".format(dataset.get("title"),dataset.get("id")), 'info')

                if confirm_each:

                    if click.confirm('🟢 Proceed with update?'):
                        logecho( "Proceeding with update ...", "info" )
                    else: 
                        logecho( "Update cancelled", "warning" )
                        continue

                try:

                    if len(json.dumps(spatial_full)) < new_size:
                        new_spatial_extent = json.dumps(spatial_full)
                    else:
                        new_spatial_extent = h.simplify_geojson_by_size(ctx,spatial_full, new_size)
                    if patch_fn_set_spatial_data(
                                ctx,
                                dataset,
                                {
                                    "spatial_extent": new_spatial_extent,
                                    "spatial_full": json.dumps(spatial_full)
                                }
                            ):
                        logecho( "Updated spatial_simp on dataset \"{}\"".format(dataset['name']), "info" )
                    else:
                        logecho( "Error updating spatial_simp on dataset \"{}\"".format(dataset['name']), "info" )

                except Exception as e:
                    logecho( e )
                    sys.exit()

@twdhcli.command()
@click.option('--ids',
              required=False,
              default=None,
              help='list of dataset ids to show')
@click.pass_context
def show_datasets(ctx,ids):
    """
    Show datasets
    """

    twdh = ctx.obj['twdh']
    logecho = ctx.obj['logecho']

    datasets = h.fetch_datasets(ctx, ids)

    for dataset in datasets:
        logecho("{}: {}".format(dataset["name"], str(dataset)), 'info')


@twdhcli.command()
@click.option('--ids',
              required=False,
              default=None,
              help='dataset state report')
@click.pass_context
def dataset_state_report(ctx,ids):
    """
    Print a report of dataset states
    """

    twdh = ctx.obj['twdh']
    logecho = ctx.obj['logecho']

    data_admin_approved = ['approved','unapproved']
    state = ['active','draft']
    private = ['true','false']

    results = []
    for d in data_admin_approved:
        for s in state:
            for p in private:
                result = twdh.action.package_search( 
                        fq_list=[ 
                            'type:dataset',
                            'data_admin_approved:{}'.format(d), 
                            'state:{}'.format(s), 
                            'private:{}'.format(p) 
                        ],
                        include_private=True,
                        include_drafts=True
                    ) 
                results.append( result)
                logecho('data_admin_approved={}/state={}/private={}: {}'.format( 
                    d, 
                    s, 
                    p, 
                    result['count'] 
                ) )

    c = 0
    for r in results:
        c+= r['count']
    logecho('{} datasets'.format(c))

@twdhcli.command()
@click.pass_context
def get_unapproved_public_active_datasets(ctx):
    """
    Show unapproved public active datasets
    """

    twdh = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    count = 0

    results = twdh.action.package_search(
        fq_list=[
            'data_admin_approved:unapproved',
            'state:active',
            'private:false'
        ],
        rows=10000
    )
    count = results['count']
    if results['count'] > 0:
        for result in results['results']:
            logecho(result['id'], 'info')
        logecho( "{results['count']} unapproved, public, active datasets found.", "info" )
    else:
        logecho( "No unapproved, public, active datasets found. That's a good thing!", "info" )

    results = twdh.action.package_search(
        fq_list=[
            '-data_admin_approved:[* TO *]',
        ],
        rows=10000
    )
    count = results['count']
    if results['count'] > 0:
        for result in results['results']:
            logecho(result['id'], 'info')
        logecho( f"{results['count']} datasets found missing `data_admin_approved` field.", "error" )
    else:
        logecho( "No public, active datasets missing a `data_admin_approved` attribute found. That's a good thing!", "info" )


@twdhcli.command()
@click.pass_context
def get_approved_private_draft_datasets(ctx):
    """
    Show approved private draft datasets
    """

    twdh = ctx.obj['twdh']
    logecho = ctx.obj['logecho']


    results = twdh.action.package_search(
        fq_list=[
            'data_admin_approved:approved',
            'state:draft',
            'private:true'
        ]
    )
    if results['count'] > 0:
        for result in results['results']:
            logecho(result['id'], 'info')
    else:
        logecho( 'No approved, private, draft datasets found. That\'s a good thing!', 'info' )


@twdhcli.command()
@click.option('--ids',
              required=False,
              default=None,
              help='list of dataset ids to show')
@click.pass_context
def show_applications(ctx,ids):
    """
    Show applications
    """

    twdh = ctx.obj['twdh']
    logecho = ctx.obj['logecho']

    datasets = h.fetch_datasets(ctx, ids, 'application')

    for dataset in datasets:
        logecho("{}: {}".format(dataset["name"], str(dataset)), 'info')


@twdhcli.command()
@click.option('--ids',
              required=False,
              default=None,
              help='list of dataset ids to show')
@click.pass_context
def list_datasets(ctx,ids):
    """
    List datasets
    """

    twdh = ctx.obj['twdh']
    logecho = ctx.obj['logecho']

    datasets = h.fetch_datasets(ctx, ids)

    for dataset in datasets:
        logecho(dataset["name"], 'info')


@twdhcli.command()
@click.option('--ids',
              required=False,
              default=None,
              help='list of dataset ids to show')
@click.pass_context
def list_applications(ctx,ids):
    """
    List applications
    """

    twdh = ctx.obj['twdh']
    logecho = ctx.obj['logecho']

    datasets = h.fetch_datasets(ctx, ids, 'application')

    for dataset in datasets:
        logecho(dataset["name"], 'info')

@twdhcli.command()
@click.option('--ids',
              required=False,
              default=None,
              help='list of dataset spatial stats to show')
@click.option('--csvout',
              type=click.Path(),
              default='./spatial-stats.csv',
              show_default=True,
              help='The full path of the CSV output file.')
@click.pass_context
def spatial_stats(ctx,ids,csvout):
    """
    Get spatial stats of datasets and export them to a CSV
    """

    h.spatial_stats( ctx, ids, csvout )

@twdhcli.command()
@click.option('--host',
              required=False,
              help='TWDH CKAN host')
@click.option('--apikey',
              required=False,
              help='TWDH CKAN API key to use if authentication is required.')
@click.option(
    "--confirm-wipe",
    is_flag=True,
    default=False,
    help="Required. Confirms you understand all destination CKAN data will be deleted/purged."
)
@click.pass_context
def wipe_data(ctx, host, apikey, confirm_wipe):
    """
    Wipe existing CKAN data from the current host using CKAN API delete/purge endpoints.

    This command is intended only for local/DEV.
    PROD is blocked by safety checks.
    """
    logecho = ctx.obj["logecho"]

    if apikey is None:
        apikey = ctx.obj['apikey']

    if host is None:
        host = ctx.obj['host']

    try:
        dest_twdh = ckanapi.RemoteCKAN(
            host,
            apikey=apikey,
            user_agent='twdhcli/' + version
        )

    except Exception as e:
        raise click.ClickException(
            "Cannot connect safely to destination host {}: {}".format(host, e)
        )

    try:
        h.assert_not_prod_destination(host)

    except RuntimeError as e:
        raise click.ClickException(str(e))

    if not confirm_wipe:
        raise click.ClickException(
            "Refusing to wipe data without --confirm-wipe."
        )

    ph.wipe_destination(dest_twdh, logecho)

@twdhcli.command()
@click.option('--dest-host', required=True, help='Destination CKAN host. Must not be PROD.')
@click.option('--snapshot-dir', default='./twdh-snapshots', show_default=True)
@click.pass_context
def clone(ctx, dest_host, snapshot_dir):
    """
    Clone from an existing snapshot directory into DEV/local.
    """
    logecho = ctx.obj['logecho']

    try:
        h.assert_not_prod_destination(dest_host)
        snapshot_path = h.validate_snapshot_dir(snapshot_dir)

    except RuntimeError as e:
        raise click.ClickException(str(e))

    dest_apikey = None
    if dest_apikey is None:
        dest_apikey = ctx.obj['apikey']

    try:
        dest_twdh = ckanapi.RemoteCKAN(
            dest_host,
            apikey=dest_apikey,
            user_agent='twdhcli/' + version
        )

    except Exception as e:
        raise click.ClickException(
            "Cannot connect safely to destination host {}: {}".format(dest_host, e)
        )

    logecho("Clone input snapshot: {}".format(snapshot_path), "info")
    logecho(
        "Destination connected: {} ".format(
            dest_host,
        ),
        "info",
    )

    restore_report = ch.restore_snapshot(
        dest_twdh=dest_twdh,
        snapshot_dir=str(snapshot_path),
        logecho=logecho,
    )

    validate_report = ch.validate_clone_basic(dest_twdh, str(snapshot_path), logecho)

    logecho(
        "Clone restore report: {}".format(json.dumps(restore_report, indent=2)),
        "info",
    )
    logecho("Clone completed without wiping destination data.", "celebration")

@twdhcli.command("migrate-secondary-tags")
@click.option('--ids',
              required=False,
              default=None,
              help='Space-separated dataset ids or names to migrate')
@click.pass_context
def migrate_secondary_tags(ctx, ids):
    """
    Move secondary_tags into primary_tags and sync tag_string.
    """
    twdh = ctx.obj['twdh']
    logecho = ctx.obj['logecho']
    test_run = ctx.obj['test_run']

    datasets = h.fetch_datasets(ctx, ids, "dataset")

    logecho("Found {} datasets to check.".format(len(datasets)), "info")

    migrated = 0
    skipped = 0
    failed = 0

    for dataset in datasets:
        try:
            dataset = twdh.action.package_show(id=dataset.get("id"))

            name = dataset.get("name")
            title = dataset.get("title") or name

            primary_tags = dataset.get("primary_tags") or []
            secondary_tags = dataset.get("secondary_tags") or []

            if isinstance(primary_tags, str):
                primary_tags_list = []

                for tag in primary_tags.split(","):
                    tag = tag.strip()  
                    if tag:            
                        primary_tags_list.append(tag)

                primary_tags = primary_tags_list

            if not primary_tags and not secondary_tags:
                skipped += 1
                logecho("Skipping {}: no primary_tags or secondary_tags".format(name), "info")
                continue

            merged_tags = []

            for tag in primary_tags + secondary_tags:
                if tag not in merged_tags:
                    merged_tags.append(tag)

            logecho("", "divider")
            logecho("Dataset: {} ({})".format(title, name), "info")
            logecho("primary_tags before: {}".format(primary_tags), "info")
            logecho("secondary_tags before: {}".format(secondary_tags), "info")
            logecho("tag_string after: {}".format(", ".join(merged_tags)), "info")

        
            if test_run:
                skipped += 1
                logecho("test-run enabled, not patching {}".format(name), "warning")
                continue

            twdh.action.package_patch(
                id=dataset.get("id"),
                primary_tags=[],
                tag_string=", ".join(merged_tags),
                secondary_tags=[]
            )

            migrated += 1
            logecho("Migrated {}".format(name), "celebration")

        except Exception as e:
            failed += 1
            logecho("Failed to migrate {}: {}".format(dataset.get("name"), e), "error")

    logecho("", "divider")
    logecho(
        "Done. migrated={}, skipped={}, failed={}".format(migrated, skipped, failed),
        "celebration" if failed == 0 else "warning"
    )

if __name__ == '__main__':
    twdhcli(obj={},auto_envvar_prefix='TWDHCLI')
