'''
This is the class to handle all the NIRC2 specific attributes
'''

import instrument
import datetime as dt
import numpy as np
import scipy.stats
import os
import subprocess
from socket import gethostname
from common import *
import logging
log = logging.getLogger('koa_dep')


class Nirc2(instrument.Instrument):

    def __init__(self, instr, filepath, reprocess, transfer, **kwargs):

        super().__init__(instr, filepath, reprocess, transfer, **kwargs)

        # Set any unique keyword index values here
        self.keymap['OFNAME'] = 'FILENAME'

        self.isImageCube = False
        self.isPolarimetry = False

    def run_dqa(self):
        '''Run all DQA checks unique to this instrument.'''

        funcs = [
            {'name':'set_telnr',        'crit': True},
            {'name':'set_ut',           'crit': True}, # may need to delete duplicate UTC?
            {'name':'set_koaimtyp',     'crit': True}, # imagetyp
            {'name':'set_semester',     'crit': True},
            {'name':'set_prog_info',    'crit': True},
            {'name':'set_propint',      'crit': True},
            {'name':'set_ofName',       'crit': True},
            {'name':'set_wavelengths',  'crit': False},
            {'name':'set_detdisp',      'crit': False},
            {'name':'set_isao',         'crit': False},
            {'name':'set_ispol',        'crit': False},
            {'name':'set_wcs',          'crit': False},
            {'name':'set_elaptime',     'crit': False},
            {'name':'set_instr_status', 'crit': False}, # inststat
            {'name':'set_weather',      'crit': False},
            {'name':'set_image_stats',  'crit': False}, # IM* and PST*, imagestat
            {'name':'set_npixsat',      'crit': False}, 
            {'name':'set_nlinear',      'crit': False},
            {'name':'set_sig2nois',     'crit': False},
            {'name':'set_oa',           'crit': False},
            {'name':'set_dqa_date',     'crit': False},
            {'name':'set_dqa_vers',     'crit': False},
            {'name':'set_datlevel',     'crit': False,  'args': {'level':0}},
        ]
        return self.run_functions(funcs)


    def get_dir_list(self):
        '''
        Function to generate the paths to all the NIRC2 accounts, including engineering
        Returns the list of paths
        '''
        dirs = []
        path = '/s/sdata90'
        for i in range(5):
            joinSeq = (path, str(i), '/nirc')
            path2 = ''.join(joinSeq)
            for j in range(1,11):
                joinSeq = (path2, str(j))
                path3 = ''.join(joinSeq)
                dirs.append(path3)
            joinSeq = (path2, '2eng')
            path3 = ''.join(joinSeq)
            dirs.append(path3)
        return dirs

    def get_prefix(self):
        if self.get_keyword('INSTRUME') == self.instr:
            prefix = 'N2'
        else:
            prefix = ''
        return prefix

    def set_instr(self):
        '''
        Check OUTDIR to verify NIRC2 and add INSTRUME
        '''
        if self.get_keyword('INSTRUME', default='') != '':
            return True
        if 'nirc' in self.get_keyword('OUTDIR'):
            #update instrument
            self.set_keyword('INSTRUME', 'NIRC2', 'KOA: Instrument')

        return True

    def make_koaid(self):
        '''
        Calls the main class make_koaid() and updates koaid,
        if needed, for raw image cube files.
        '''
        koaid = super().make_koaid()
        if koaid:
            # FILETYPE = unprocessed/processed
            filetype = self.get_keyword('LEV0TYPE')
            # For case before FILETYPE existed
            if filetype == None:
                if len(self.fits_hdu) > 1:
                    self.isImageCube = True
            else:
                if filetype.lower() == 'unprocessed':
                    self.isImageCube = True
            if self.isImageCube == True:
                koaid += '_unp'
                self.rtui = False

        return koaid

    def set_image_stats(self):
        # Skip if this an image cube
        if self.isImageCube:
            return True
        return super().set_image_stats()

    def set_koaimtyp(self):
        '''
        Add KOAIMTYP based on algorithm
        Calls get_koaimtyp for algorithm
        '''

        # New for the NIRC2 upgrade - use IMTYPE first
        imtype = self.get_keyword('IMTYPE')

        #map to KOAIMTYP value
        koaimtyp = 'undefined'
        validValsMap = {
            'arclamp'    : 'arclamp',
            'bias'       : 'bias',
            'calib'      : 'calib',
            'calibration': 'calib',
            'dark'       : 'dark',
            'domeflat'   : 'domeflat',
            'flatlamp'   : 'flatlamp',
            'flatlampoff': 'flatlampoff',
            'standard'   : 'object',
            'object'     : 'object',
        }

        if (imtype != None and imtype.lower() in validValsMap):
            koaimtyp = validValsMap[imtype.lower()]

        #use algorithm
        else:
            koaimtyp = self.get_koaimtyp()

        if (koaimtyp == 'undefined'):
            log.info('set_koaimtyp: Could not determine KOAIMTYP value')
            #self.log_warn("KOAIMTYP_UDF")

        #update keyword
        self.set_keyword('KOAIMTYP', koaimtyp, 'KOA: Image type')
        
        return True

        
    def get_koaimtyp(self):
        '''
        Sets koaimtyp based on keyword values
        Updated April 18, 2022 after discussion with CarlosA
        '''

        # If shutter is closed, then this is a dark
        shrname = self.get_keyword('SHRNAME', default='')
        if shrname.lower() == 'closed':
            return 'dark'

        obsfname = self.get_keyword('OBSFNAME', default='').lower()
        domestat = self.get_keyword('DOMESTAT', default='').lower()
        axestat  = self.get_keyword('AXESTAT',  default='').lower()

        # OBSFNAME = telescope is light coming from the telescope
        # Can be object, flatlamp, flatlampoff
        stat = ['tracking', 'slewing', 'in position']
        if obsfname == 'telescope':
            flspectr = self.get_keyword('FLSPECTR', default='')
            flimagin = self.get_keyword('FLIMAGIN', default='')
            if flimagin.lower() == 'on' or flspectr.lower() == 'on':
                if self.is_at_domeflat():
                    return 'flatlamp'
                else:
                    log.info('get_koaimtyp: OBSFNAME=telescope, flat lamp on but not at dome flat position')
                    return 'undefined'
            if domestat in stat and axestat in stat:
                return 'object'
            else:
                if self.is_at_domeflat():
                    return 'flatlampoff' # check for tel position?

            log.info(f'get_koaimtyp: OBSFNAME=telescope, not tracking (DOMESTAT={domestat}, '
                     f'AXESTAT={axestat}) and not at dome flat position')
            return 'undefined'

        # OBSFNAME = telsim is for internal calibrations
        # Can be arclamp or flatlamp/flatlampoff
        if obsfname == 'telsim':
            # Check if any calibration lamps are on
            lamppwr  = self.get_keyword('LAMPPWR',  default='')
            argonpwr = self.get_keyword('ARGONPWR', default='')
            xenonpwr = self.get_keyword('XENONPWR', default='')
            kryptpwr = self.get_keyword('KRYPTPWR', default='')
            neonpwr  = self.get_keyword('NEONPWR',  default='')
            if 1 in [argonpwr, xenonpwr, kryptpwr, neonpwr]:
                return 'arclamp'
            if lamppwr == 1:
                return 'flatlamp'

            log.info('get_koaimtyp: OBSFNAME=telsim but no arc or flat lamp powered')
            return 'undefined'

        # Other OBSFNAME values
        return 'calib'


    def set_wavelengths(self):
        '''
        Sets WAVERED, WAVEBLUE, and WAVECNTR
        '''
        #get current wave values from header
        maxwave = float(self.get_keyword('MAXWAVE'))
        minwave = float(self.get_keyword('MINWAVE'))
        cenwave = float(self.get_keyword('CENWAVE'))
        #if minwave=0.0 and maxwave=5.0, set minwave=0.9
        if minwave == 0.0:
            if maxwave == 5.0:
                minwave = 0.9
            #if min/max/center=0, set to null
            elif maxwave == 0 and cenwave == 0:
                maxwave='null'
                minwave='null'
                cenwave='null'
            else:
                minwave='null'

        self.set_keyword('WAVERED',maxwave,'KOA: Maximum Wavelength')
        self.set_keyword('WAVEBLUE',minwave,'KOA: Minimum Wavelength')
        self.set_keyword('WAVECNTR',cenwave,'KOA: Center Wavelength')
        return True

    def set_detdisp(self):
        '''
        Sets detector mode, gain, read noise and dispersion
        '''
        detmode = 'null'
        disp = 'unknown'
        #get grsname
        if self.get_keyword('GRSNAME'):
            #logic for detmode
            grsname = (self.get_keyword('GRSNAME')).replace(' ','')
            if grsname in ['lowres','medres','GR1','GR2']:
                detmode = 'spec'
            else:
                detmode = 'image'
            #logic for disp
            if grsname == 'lowres':
                disp = 'low'
            elif grsname == 'medres':
                disp = 'medium'

        self.set_keyword('DETMODE',detmode,'KOA: Detector Mode')
        self.set_keyword('DISPERS',disp,'KOA: Dispersion')
        # Not needed for archon 20240718
        if self.get_keyword('DETGAIN', False) == None:
            self.set_keyword('DETGAIN',4,'KOA: Detector Gain')
        if self.get_keyword('DETRN', False) == None:
            self.set_keyword('DETRN',39,'KOA: Detector Read Noise')
        return True

    def set_wcs(self):
        '''
        Set the WCS keywords for NIRC2 images
        '''
        # Skip if this an image cube
        if self.isImageCube or self.isPolarimetry:
            return True

        pixscale = radecsys = wcsdim = 'null'
        crval1 = crval2 = crpix1 = crpix2 = 'null'
        cd1_1 = cd1_2 = cd2_1 = cd2_2 = 'null'
        ltm1_1 = ltm2_2 = 'null'
        ctype1 = ctype2 = 'null'
        wat0_001 = wat1_001 = wat2_001 = 'null'

        # Get header keywords

        rakey    = self.get_keyword('RA')
        deckey   = self.get_keyword('DEC')
        equinox  = self.get_keyword('EQUINOX')
        camname  = self.get_keyword('CAMNAME', default='')
        naxis1   = self.get_keyword('NAXIS1')
        naxis2   = self.get_keyword('NAXIS2')
        pa       = self.get_keyword('ROTPOSN')
        rotmode  = self.get_keyword('ROTMODE')
        parantel = self.get_keyword('PARANTEL', default='')
        parang   = self.get_keyword('PARANG')
        el       = self.get_keyword('EL')

        if isinstance(parantel, str) and (parantel == '' or 'error' in parantel.lower()): parantel = parang 
        mode =  rotmode[0:4]
       
        # Logic added 4/16/2012 
        # special PA calculation determine by rotmode below  
        # instead of one formula   pa = double ( rotpposn + parantel - el )

        paCalc = lambda x,y,z: float(x) + float(y) - float(z)
        if mode in ['posi', 'vert', 'stat'] and camname in ['narrow', 'medium', 'wide']:
            if mode == 'posi':   
                pa1 = paCalc(pa, 0, 0)
            elif mode == 'vert': 
                pa1 = paCalc(pa, parantel, 0)
            elif mode == 'stat': 
                pa1 = paCalc(pa, parantel, el)

            raindeg = 1

            # Pixel scale and PA offset by camera name

            pixscale = {'narrow':0.009952, 'medium':0.019829, 'wide':0.039686}
            pazero = {'narrow':0.448, 'medium':0.7, 'wide':0.7} # narrow = 0.7-0.252, correction from Yelda etal 2010

            crval1 = convert_ra_dec_to_degrees('RA', rakey)
            crval2 = convert_ra_dec_to_degrees('DEC', deckey)

            sign = 1
            pa = pa1 - pazero[camname]
            pa *= np.pi / 180.0
            pa *= -1.0

            cd1_1 = -sign * pixscale[camname] * np.cos(pa) / 3600.0
            cd2_2 =  sign * pixscale[camname] * np.cos(pa) / 3600.0
            cd1_2 = -sign * pixscale[camname] * np.sin(pa) / 3600.0
            cd2_1 = -sign * pixscale[camname] * np.sin(pa) / 3600.0

            pixscale = round(float(pixscale[camname]), 6)

            cd1_1 = round(float(cd1_1), 12)
            cd1_2 = round(float(cd1_2), 12)
            cd2_1 = round(float(cd2_1), 12)
            cd2_2 = round(float(cd2_2), 12)

            crpix1 = round(float((naxis1 + 1) / 2.0), 2)
            crpix2 = round(float((naxis2 + 1) / 2.0), 2)
     
            # check the equinox
            # fk4 = 1950
            # fk5 = 2000
            if equinox == 2000: 
                radecsys = 'FK5'
            else:               
                radecsys = 'FK4'
            # Fixed values
            wcsdim = 2
            ltm1_1 = ltm2_2 = 1.0
            ctype1 = 'RA---TAN'
            ctype2 = 'DEC--TAN'
            wat0_001 = 'system=image'
            wat1_001 = 'wtype=tan axtype=ra'
            wat2_001 = 'wtype=tan axtype=dec'

        # Add header keywords

        self.set_keyword('PIXSCALE', pixscale, 'KOA: Pixel scale')
        self.set_keyword('PIXSCAL1', pixscale, 'KOA: Pixel scale, horizontal axis')
        self.set_keyword('PIXSCAL2', pixscale, 'KOA: Pixel scale, vertical axis')
        self.set_keyword('CRPIX1', crpix1, 'KOA: Reference pixel, horizontal axis')
        self.set_keyword('CRPIX2', crpix2, 'KOA: Reference pixel, vertical axis')
        self.set_keyword('CRVAL1', crval1, 'KOA: WCS value at the reference pixel, horizontal axis')
        self.set_keyword('CRVAL2', crval2, 'KOA: WCS value at the reference pixel, vertical axis')
        self.set_keyword('CTYPE1', ctype1, 'KOA: WCS Type, horizontal coordinate')
        self.set_keyword('CTYPE2', ctype2, 'KOA: WCS Type, vertical coordinate')
        self.set_keyword('WAT0_001', wat0_001, 'KOA: coordinate system')
        self.set_keyword('WAT1_001', wat1_001, 'KOA: coordinate system')
        self.set_keyword('WAT2_001', wat2_001, 'KOA: coordinate system')
        self.set_keyword('WCSDIM', wcsdim, 'KOA: Number of WCS dimensions')
        self.set_keyword('LTM1_1', ltm1_1, 'KOA: CCD to image transformation')
        self.set_keyword('LTM2_2', ltm2_2, 'KOA: CCD to image transformation')
        self.set_keyword('CD1_1', cd1_1, 'KOA: Coordinate transformation matrix')
        self.set_keyword('CD1_2', cd1_2, 'KOA: Coordinate transformation matrix') 
        self.set_keyword('CD2_1', cd2_1, 'KOA: Coordinate transformation matrix') 
        self.set_keyword('CD2_2', cd2_2, 'KOA: Coordinate transformation matrix') 
        self.set_keyword('RADECSYS', radecsys, 'KOA: The system of the coordinates')
        return True

    def set_elaptime(self):
        '''
        Fixes missing ELAPTIME keyword
        '''
        #skip if it exists
        if self.get_keyword('ELAPTIME', False) != None: 
            return True

        coadds = self.get_keyword('COADDS')
        if (coadds == None):
            self.log_warn("SET_ELAPTIME_ERROR")
            return False

        itime  = self.get_keyword('TRUITIME')
        if (itime == None):
            itime = self.get_keyword('ITIME')
            if (itime == None):
                self.log_warn('SET_ELAPTIME_ERROR')
                return False

        #update elaptime val (seconds)
        elaptime = round(itime * coadds, 5)
        self.set_keyword('ELAPTIME', elaptime, 'KOA: Total integration time')
        
        return True

    def set_ofName(self):
        '''
        Sets OFNAME to value of FILENAME
        '''
        filename = self.get_keyword('FILENAME', False)
        if filename == None:
            self.log_error('SET_OFNAME_ERROR')
            return False

        self.set_keyword('OFNAME', filename,'KOA: Original Filename')
        return True

    def set_instr_status(self):
        ''' 
        Sets instrument status
        '''
        inststat = 0
        #check PSINAME and PSONAME
        if self.get_keyword('PSINAME') and self.get_keyword('PSONAME'):
            psiname = (self.get_keyword('PSINAME')).replace(' ','')
            psoname = (self.get_keyword('PSONAME')).replace(' ','')
            if psiname == 'blank_center' or psoname == 'blank_center':
                inststat = 0
            else:
                inststat = 1
        else:
            inststat = -1

        self.set_keyword('INSTSTAT',inststat,'KOA: Instrument Status')

        return True
        

    def set_isao(self):
        '''
        Sets AO status
        '''
        self.set_keyword('ISAO','yes','KOA: AO status')
        return True


    def set_ispol(self):
        '''
        Sets Polarimetry status with the ISPOL keyword: yes = NIRC2p, no = NIRC2
        '''
        ispol = 'no'
        instrume = self.get_keyword('INSTRUME')
        fwoname = self.get_keyword('FWONAME')

        if instrume.startswith('NIRC2p') or fwoname.lower() == 'wollaston':
            ispol = 'yes'
            self.isPolarimetry = True

        self.set_keyword('ISPOL', ispol, 'KOA: NIRC2 Polarimetry Data')
        return True


    def set_npixsat(self):
        # Skip if this an image cube
        if self.isImageCube:
            return True

        satVal = self.get_keyword('COADDS')*18000.0
        return super().set_npixsat(satVal=satVal)


    def set_nlinear(self, satVal=None):
        '''
        Determines number of saturated pixels above linearity, adds NLINEAR to header
        '''
        # Skip if this an image cube
        if self.isImageCube:
            return True

        if satVal == None:
            satVal = self.get_keyword('COADDS')*5000.0            
        if satVal == None:
            self.log_warn("SET_NLINEAR_ERROR")
            return False

        image = self.fits_hdu[0].data     
        linSat = image[np.where(image >= satVal)]
        nlinSat = len(image[np.where(image >= satVal)])
        self.set_keyword('NLINEAR', nlinSat, 'KOA: Number of pixels above linearity')
        self.set_keyword('NONLIN', int(satVal), 'KOA: 3% nonlinearity level (80% full well)')
        return True


    def set_sig2nois(self):
        '''
        Calculates S/N for CCD image
        '''
        # Skip if this an image cube
        if self.isImageCube:
            return True

        image = self.fits_hdu[0].data

        naxis1 = self.get_keyword('NAXIS1')
        naxis2 = self.get_keyword('NAXIS2')

        c = [naxis1/2, naxis2/2]

        wsize = 10
        spaflux = []
        for i in range(wsize, int(naxis2)-wsize):
            spaflux.append(np.median(image[i, int(c[1])-wsize:int(c[1])+wsize]))

        maxflux = np.max(spaflux)
        minflux = np.min(spaflux)

        sig2nois = np.fix(np.sqrt(np.abs(maxflux - minflux)))
        if np.isnan(sig2nois): sig2nois = 'null'

        self.set_keyword('SIG2NOIS', sig2nois, 'KOA: S/N estimate near image spectral center')

        return True


    def run_drp(self):
        '''
        Run the NIRC2 DRP
        '''

        # WHAT TO DO HERE FOR RTI?
        return True

        drp = self.config[self.instr]['DRP']
        if os.path.isfile(drp):
            drp = f"{drp} {self.dirs['output']}"

            cmd = []
            for word in drp.split(' '):
                cmd.append(word)

            log.info(f'run_drp: Running DRP command: {" ".join(cmd)}')
            p = subprocess.Popen(cmd)
            p.wait()
            log.info('run_drp: DRP finished')

        return True


    def run_psfr(self):
        '''
        Starts psfr process that runs parallel with DQA
        '''

        # WHAT TO DO HERE FOR RTI?
        return True

        try:
            psfr = self.config[self.instr]['PSFR']
        except:
            self.log_error('RUN_PSFR_CONFIG_ERROR')
            return False

        cmd = []
        for word in psfr.split(' '):
            cmd.append(word)
        cmd.append(self.instr)
        cmd.append(self.utdate)
        host = gethostname()
        cmd.append(f"/net/{host}{self.dirs['lev0']}")

        log.info(f'run_psfr: Starting PSFR command: {" ".join(cmd)}')
        p = subprocess.Popen(cmd)

        return True


    def has_target_info(self):
        '''
        Does this fits have sensitive target info?
        '''
        return False


    def make_jpg(self):
        # Skip if this an image cube
        if self.isImageCube:
            return True
        return super().make_jpg()


    def get_drp_files_list(self, datadir, koaid, level):
        '''
        Return list of files to archive for DRP specific to NIRC2.

        QL ingest (KOA level 1)
            KOAID*.[fits,jpg]

        Science ingest (KOA level 2)
            ?
        '''
        files = []

        #level 1
        if level == 1:
            searchfiles = [
                f"{datadir}/{koaid}_drp.fits.gz",
                f"{datadir}/{koaid}_drp.jpg"
            ]
            for f in searchfiles:
                if os.path.isfile(f): files.append(f)

        if len(files) == 0:
            return False

        return files


    def get_drp_destfile(self, koaid, srcfile):
        '''
        Returns the destination of the DRP file for RTI.
        For NIRC2, destination = source file.
        '''

        return True, srcfile

